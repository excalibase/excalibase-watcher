package mysql

import (
	"errors"
	"fmt"

	"github.com/go-mysql-org/go-mysql/canal"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"
)

// verifyServer reads the server's binlog settings and the login's grants and
// refuses to start when either is wrong.
func verifyServer(c *canal.Canal, schemaName string, tables []string) error {
	settings, err := readSettings(c)
	if err != nil {
		return err
	}
	grants, err := c.Execute("SHOW GRANTS FOR CURRENT_USER()")
	if err != nil {
		return fmt.Errorf("reading the login's grants: %w", err)
	}
	lines := make([]string, 0, grants.RowNumber())
	for row := 0; row < grants.RowNumber(); row++ {
		line, err := grants.GetString(row, 0)
		if err != nil {
			return fmt.Errorf("reading the login's grants: %w", err)
		}
		lines = append(lines, line)
	}
	return checkServer(settings, lines, schemaName, tables)
}

func readSettings(c *canal.Canal) (serverSettings, error) {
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
	gipkQuery = "SELECT @@GLOBAL.show_gipk_in_create_table_and_information_schema"
	// errUnknownSystemVariable is MySQL error 1193.
	errUnknownSystemVariable = 1193
)

// readGIPKSetting reads the variable that exists from MySQL 8.0.30; an older
// server has none, which is not a problem.
func readGIPKSetting(c *canal.Canal) (string, error) {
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
