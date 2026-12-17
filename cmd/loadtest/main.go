// Command loadtest prepares and checks a k6 load test run (W5-04, RIZ-37).
//
//	loadtest migrate apply the migrations to the load-test database (loadtest/stack.sh up, before the API starts)
//	loadtest seed    migrate the load-test database, create the admin and N buyers, mint their access tokens and
//	                 create the event through the API; writes loadtest/data/users.json and run.json for k6, and
//	                 admin.json (the admin's token, to watch the dashboard during the run)
//	loadtest verify  wait for the run to settle, then check that exactly the expected number of tickets was sold
//	                 and nothing was oversold or issued twice; exits 1 when any check fails
//
// Both refuse to run against any database other than the load-test one (loadtest/docker-compose.yml), so the
// development database can never be seeded or counted by mistake. Configuration comes from the environment
// (loadtest/loadtest.env, loaded by the Makefile targets).
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
)

// loadTestDatabase is the only database name this tool works on.
const loadTestDatabase = "warticket_loadtest"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var err error
	switch os.Args[1] {
	case "migrate":
		err = runMigrate(os.Args[2:])
	case "seed":
		err = runSeed(ctx, os.Args[2:])
	case "verify":
		err = runVerify(ctx, os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
	if errors.Is(err, errChecksFailed) {
		os.Exit(1)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "loadtest %s: %v\n", os.Args[1], err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: loadtest migrate|seed|verify [flags]  (see loadtest/README.md)")
}

// guardDatabase refuses any DATABASE_URL that is not the local load-test database.
func guardDatabase(dsn string) error {
	u, err := url.Parse(dsn)
	if err != nil {
		return errors.New("DATABASE_URL is not a valid URL")
	}
	name := strings.TrimPrefix(u.Path, "/")
	host := u.Hostname()
	ip := net.ParseIP(host)
	loopback := host == "localhost" || (ip != nil && ip.IsLoopback())
	if name != loadTestDatabase || !loopback {
		return fmt.Errorf("refusing to touch database %q on %q: only %q on this machine (loadtest/docker-compose.yml) is allowed",
			name, host, loadTestDatabase)
	}
	return nil
}
