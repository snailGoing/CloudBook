package mysql

import (
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
)

func TestNormalizeDSNEnforcesUTCTimeSemantics(t *testing.T) {
	const source = "bookshelf:secret@tcp(mysql.internal:3307)/shelf?charset=utf8mb4&app_name=pull"

	normalized, err := normalizeDSN(source)
	if err != nil {
		t.Fatalf("normalizeDSN() error = %v", err)
	}
	config, err := mysqldriver.ParseDSN(normalized)
	if err != nil {
		t.Fatalf("ParseDSN(normalized) error = %v", err)
	}

	if config.User != "bookshelf" || config.Passwd != "secret" || config.Net != "tcp" || config.Addr != "mysql.internal:3307" || config.DBName != "shelf" {
		t.Fatalf("normalized connection = user %q, passwd %q, net %q, addr %q, database %q", config.User, config.Passwd, config.Net, config.Addr, config.DBName)
	}
	if config.Params["charset"] != "utf8mb4" || config.Params["app_name"] != "pull" {
		t.Fatalf("normalized parameters = %#v, want preserved application parameters", config.Params)
	}
	if !config.ParseTime {
		t.Fatal("normalized DSN parseTime = false, want true")
	}
	if config.Loc != time.UTC {
		t.Fatalf("normalized DSN location = %v, want UTC", config.Loc)
	}
	if config.Params["time_zone"] != "'+00:00'" {
		t.Fatalf("normalized DSN time_zone = %q, want '+00:00'", config.Params["time_zone"])
	}
}
