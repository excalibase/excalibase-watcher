package mysql

import (
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/canal"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
)

const (
	fakeUser = "watcher"
	fakePass = "pw"
	// answerLimit is for reads that are expected to succeed; it leaves room
	// for a loaded machine.
	answerLimit = 5 * time.Second
)

// fakeServer generates its CA and RSA keys once, on first use, which takes
// seconds on a loaded machine; serveFake calls it before any client dials.
var fakeServer = sync.OnceValue(server.NewDefaultServer)

// fakeMySQL answers the settings read from a table of scripted answers; a
// missing entry for a query is an error 1064.
type fakeMySQL struct {
	server.EmptyHandler
	answers map[string]func() (*gomysql.Result, error)
}

func (f *fakeMySQL) HandleQuery(query string) (*gomysql.Result, error) {
	if answer, ok := f.answers[query]; ok {
		return answer()
	}
	return nil, gomysql.NewError(1064, "unscripted query")
}

func (f *fakeMySQL) UseDB(string) error { return nil }

func (f *fakeMySQL) CheckUsernamePassword(string, string) bool { return true }

func serveFake(t *testing.T, handler server.Handler) string {
	t.Helper()
	fake := fakeServer()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				session, err := fake.NewConn(conn, fakeUser, fakePass, handler)
				if err != nil {
					return
				}
				for session.HandleCommand() == nil {
				}
			}()
		}
	}()
	return listener.Addr().String()
}

func textRow(t *testing.T, values ...any) func() (*gomysql.Result, error) {
	names := make([]string, len(values))
	for i := range names {
		names[i] = "c" + string(rune('a'+i))
	}
	return func() (*gomysql.Result, error) {
		resultset, err := gomysql.BuildSimpleTextResultset(names, [][]any{values})
		if err != nil {
			t.Fatal(err)
		}
		return gomysql.NewResult(resultset), nil
	}
}

func goodAnswers(t *testing.T) map[string]func() (*gomysql.Result, error) {
	return map[string]func() (*gomysql.Result, error){
		settingsQuery: textRow(t, "1", "ROW", "FULL", "ON", "ON", ""),
		gipkQuery:     textRow(t, "1"),
	}
}

func TestTheSettingsAreReadOverTheirOwnConnection(t *testing.T) {
	addr := serveFake(t, &fakeMySQL{answers: goodAnswers(t)})

	settings, err := readServerSettings(addr, fakeUser, fakePass, nil, answerLimit)

	if err != nil {
		t.Fatal(err)
	}
	if settings.RowImage != "FULL" || settings.ShowGIPK != "ON" {
		t.Fatalf("settings = %+v", settings)
	}
}

// A server that accepts and never answers ends the read by itself: nothing
// the read holds is shared with canal, so shutting canal down cannot wait on it.
func TestAServerThatNeverAnswersEndsTheReadWithinItsLimit(t *testing.T) {
	addr := serveSilent(t)

	expectEndedWithError(t, 5*time.Second, func() error {
		_, err := readServerSettings(addr, fakeUser, fakePass, nil, 300*time.Millisecond)
		return err
	})
}

// serveSilent accepts connections and never says a word on them.
func serveSilent(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		var held []net.Conn
		defer func() {
			for _, conn := range held {
				conn.Close()
			}
		}()
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			held = append(held, conn)
		}
	}()
	return listener.Addr().String()
}

// expectEndedWithError fails unless read returns an error within limit.
func expectEndedWithError(t *testing.T, limit time.Duration, read func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- read() }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a silent server answered")
		}
	case <-time.After(limit):
		t.Fatal("the read outlasted its limit")
	}
}

func TestAServerWithoutTheGIPKVariableIsReadAsNotApplicable(t *testing.T) {
	answers := goodAnswers(t)
	answers[gipkQuery] = func() (*gomysql.Result, error) {
		return nil, gomysql.NewError(errUnknownSystemVariable, "Unknown system variable")
	}
	addr := serveFake(t, &fakeMySQL{answers: answers})

	settings, err := readServerSettings(addr, fakeUser, fakePass, nil, answerLimit)

	if err != nil || settings.ShowGIPK != gipkNotApplicable {
		t.Fatalf("settings = %+v, err = %v", settings, err)
	}
}

// Any other failure of the read is a failure, never "not applicable".
func TestOtherErrorsOnTheGIPKReadAreNotTakenForNotApplicable(t *testing.T) {
	for _, code := range []uint16{1227, 1064, 1045} {
		answers := goodAnswers(t)
		answers[gipkQuery] = func() (*gomysql.Result, error) { return nil, gomysql.NewError(code, "refused") }
		addr := serveFake(t, &fakeMySQL{answers: answers})

		if _, err := readServerSettings(addr, fakeUser, fakePass, nil, answerLimit); err == nil {
			t.Errorf("error %d was taken for a server without the variable", code)
		}
	}
}

func TestTheGuardTreatsAFailedReadAsNotReady(t *testing.T) {
	read := func() (serverSettings, error) { return serverSettings{}, errors.New("boom") }
	if err := checkSettings(read); !errors.Is(err, ErrServerNotReady) {
		t.Fatalf("err = %v", err)
	}
}

// canal's session sees the session value, so that is the one read, on a fresh
// session like canal's own.
func TestTheGIPKSettingIsReadFromTheSession(t *testing.T) {
	answers := goodAnswers(t)
	delete(answers, gipkQuery)
	answers["SELECT @@SESSION.show_gipk_in_create_table_and_information_schema"] = textRow(t, "0")
	addr := serveFake(t, &fakeMySQL{answers: answers})

	settings, err := readServerSettings(addr, fakeUser, fakePass, nil, answerLimit)

	if err != nil || settings.ShowGIPK != "OFF" {
		t.Fatalf("settings = %+v, err = %v", settings, err)
	}
}

// The guard and the start-up check both read with this limit; zero would mean
// no limit at all.
func TestTheSettingsReadHasALimit(t *testing.T) {
	if settingsReadLimit <= 0 {
		t.Fatalf("settingsReadLimit = %v", settingsReadLimit)
	}
}

func TestTheGuardReadsTheSettingsTheCanalConfigPointsAt(t *testing.T) {
	addr := serveFake(t, &fakeMySQL{answers: goodAnswers(t)})

	settings, err := guardRead(&canal.Config{Addr: addr, User: fakeUser, Password: fakePass})()

	if err != nil || settings.RowImage != "FULL" {
		t.Fatalf("settings = %+v, err = %v", settings, err)
	}
}

// The guard's read gives up on a silent server by itself, so stopping the
// watcher never waits on it.
func TestTheGuardsReadEndsOnASilentServer(t *testing.T) {
	t.Parallel()
	read := guardRead(&canal.Config{Addr: serveSilent(t), User: fakeUser, Password: fakePass})

	expectEndedWithError(t, settingsReadLimit+5*time.Second, func() error {
		_, err := read()
		return err
	})
}

func TestTheStartUpCheckEndsOnASilentServer(t *testing.T) {
	t.Parallel()
	cfg := &canal.Config{Addr: serveSilent(t), User: fakeUser, Password: fakePass}

	expectEndedWithError(t, settingsReadLimit+5*time.Second, func() error {
		return verifyServer(cfg, "app", nil)
	})
}

func TestTheStartUpCheckReadsTheSettingsAndGrantsTheCanalConfigPointsAt(t *testing.T) {
	answers := goodAnswers(t)
	answers["SHOW GRANTS FOR CURRENT_USER()"] = textRow(t, "GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO `cdc`@`%`")
	cfg := &canal.Config{Addr: serveFake(t, &fakeMySQL{answers: answers}), User: fakeUser, Password: fakePass}

	if err := verifyServer(cfg, "shop", nil); err != nil {
		t.Fatal(err)
	}
}

func TestTheStartUpCheckRefusesALoginWithoutGrants(t *testing.T) {
	answers := goodAnswers(t)
	answers["SHOW GRANTS FOR CURRENT_USER()"] = textRow(t, "GRANT USAGE ON *.* TO `cdc`@`%`")
	cfg := &canal.Config{Addr: serveFake(t, &fakeMySQL{answers: answers}), User: fakeUser, Password: fakePass}

	if err := verifyServer(cfg, "shop", nil); !errors.Is(err, ErrServerNotReady) {
		t.Fatalf("err = %v", err)
	}
}
