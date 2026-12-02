package mysql

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"time"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/client"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"
)

// settingsReadLimit bounds the dial and each read and write of the settings
// read; it limits every wait on the server, not the read as a whole.
const settingsReadLimit = 10 * time.Second

// queryer is what a connection of either kind offers the readers below.
type queryer interface {
	Execute(command string, args ...any) (*gomysql.Result, error)
}

// withTimedConn runs fn on a connection of its own with a limit on every read
// and write. canal's connection has none, and a read stuck on it would hold
// canal's lock and keep it from ever closing.
func withTimedConn(addr, user, password string, tlsConfig *tls.Config, limit time.Duration, fn func(queryer) error) error {
	// ConnectWithTimeout in go-mysql v1.17.0 ignores its timeout and always
	// dials with 10 seconds; ConnectWithContext passes it to the dialer.
	conn, err := client.ConnectWithContext(context.Background(), addr, user, password, "", limit, func(c *client.Conn) error {
		c.ReadTimeout, c.WriteTimeout = limit, limit
		if tlsConfig != nil {
			c.SetTLSConfig(tlsConfig)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("connecting to read the server's state: %w", err)
	}
	defer conn.Close()
	return fn(conn)
}

// readServerSettings reads the binlog settings over a connection of its own.
func readServerSettings(addr, user, password string, tlsConfig *tls.Config, limit time.Duration) (serverSettings, error) {
	var settings serverSettings
	err := withTimedConn(addr, user, password, tlsConfig, limit, func(c queryer) (err error) {
		settings, err = readSettings(c)
		return err
	})
	return settings, err
}

// guardRead is the read the running guard repeats: each call goes over a
// connection of its own with settingsReadLimit, never over canal's.
func guardRead(cfg *canal.Config) func() (serverSettings, error) {
	return func() (serverSettings, error) {
		return readServerSettings(cfg.Addr, cfg.User, cfg.Password, cfg.TLSConfig, settingsReadLimit)
	}
}

// verifyServer reads the server's binlog settings and the login's grants and
// refuses to start when either is wrong.
func verifyServer(cfg *canal.Config, schemaName string, tables []string) error {
	var settings serverSettings
	var lines []string
	err := withTimedConn(cfg.Addr, cfg.User, cfg.Password, cfg.TLSConfig, settingsReadLimit, func(c queryer) (err error) {
		if settings, err = readSettings(c); err != nil {
			return err
		}
		lines, err = readGrants(c)
		return err
	})
	if err != nil {
		return err
	}
	return checkServer(settings, lines, schemaName, tables)
}

func readGrants(c queryer) ([]string, error) {
	grants, err := c.Execute("SHOW GRANTS FOR CURRENT_USER()")
	if err != nil {
		return nil, fmt.Errorf("reading the login's grants: %w", err)
	}
	lines := make([]string, 0, grants.RowNumber())
	for row := 0; row < grants.RowNumber(); row++ {
		line, err := grants.GetString(row, 0)
		if err != nil {
			return nil, fmt.Errorf("reading the login's grants: %w", err)
		}
		lines = append(lines, line)
	}
	return lines, nil
}

func readSettings(c queryer) (serverSettings, error) {
	var settings serverSettings
	result, err := c.Execute(settingsQuery)
	if err != nil {
		return settings, fmt.Errorf("reading binlog settings: %w", err)
	}
	if result.RowNumber() != 1 || result.ColumnNumber() != 6 {
		return settings, fmt.Errorf("reading binlog settings: unexpected result of %d rows", result.RowNumber())
	}
	fields := []*string{&settings.LogBin, &settings.BinlogFormat, &settings.RowImage, &settings.GTIDMode, &settings.EnforceGTID,
		&settings.RowValueOptions}
	for i, field := range fields {
		if *field, err = result.GetString(0, i); err != nil {
			return settings, fmt.Errorf("reading binlog settings: %w", err)
		}
	}
	settings.ShowGIPK, err = readGIPKSetting(c)
	return settings, err
}

const (
	// The session value is what decides whether canal's session sees the
	// column; a fresh session takes it from the global one or init_connect.
	gipkQuery = "SELECT @@SESSION.show_gipk_in_create_table_and_information_schema"
	// errUnknownSystemVariable is MySQL error 1193.
	errUnknownSystemVariable = 1193
)

// readGIPKSetting reads the variable that exists from MySQL 8.0.30; an older
// server has none, which is not a problem.
func readGIPKSetting(c queryer) (string, error) {
	result, err := c.Execute(gipkQuery)
	if err != nil {
		var mysqlErr *gomysql.MyError
		if errors.As(err, &mysqlErr) && mysqlErr.Code == errUnknownSystemVariable {
			return gipkNotApplicable, nil
		}
		return "", fmt.Errorf("reading show_gipk_in_create_table_and_information_schema: %w", err)
	}
	value, err := result.GetString(0, 0)
	if err != nil {
		return "", fmt.Errorf("reading show_gipk_in_create_table_and_information_schema: %w", err)
	}
	return onOff(value), nil
}

// onOff names the 1 and 0 a boolean variable reads back as.
func onOff(value string) string {
	switch value {
	case "1":
		return "ON"
	case "0":
		return "OFF"
	}
	return value
}

// serverGTIDSets returns the transactions the server has executed and the
// ones whose binlogs it has purged.
func serverGTIDSets(c *canal.Canal) (executed, purged gomysql.GTIDSet, err error) {
	if executed, err = queryGTIDSet(c, "executed"); err != nil {
		return nil, nil, err
	}
	if purged, err = queryGTIDSet(c, "purged"); err != nil {
		return nil, nil, err
	}
	return executed, purged, nil
}

func queryGTIDSet(c *canal.Canal, which string) (gomysql.GTIDSet, error) {
	result, err := c.Execute("SELECT @@GLOBAL.gtid_" + which)
	if err != nil {
		return nil, fmt.Errorf("reading the server's %s GTID set: %w", which, err)
	}
	text, err := result.GetString(0, 0)
	if err != nil {
		return nil, fmt.Errorf("reading the server's %s GTID set: %w", which, err)
	}
	set, err := parseServerGTIDSet(text)
	if err != nil {
		return nil, fmt.Errorf("parsing the server's %s GTID set: %w", which, err)
	}
	return set, nil
}
