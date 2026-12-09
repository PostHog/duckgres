package pgfederation

import (
	"context"
	"net/netip"
	"strings"
	"testing"
)

func TestParseCreateSecretAcceptsClientForms(t *testing.T) {
	want := Params{Host: "db.example.com", Port: 6543, Database: "app", User: "reader", Password: "p'w"}
	for _, stmt := range []string{
		`CREATE OR REPLACE SECRET app_db (TYPE postgres, HOST 'db.example.com', PORT 6543, DATABASE 'app', USER 'reader', PASSWORD 'p''w')`,
		`create or replace secret "app_db" (type "postgres", host 'db.example.com', port '6543', dbname 'app', user 'reader', password 'p''w');`,
		`CREATE TEMPORARY SECRET IF NOT EXISTS app_db ( TYPE POSTGRES , HOST 'db.example.com' , PORT 6543 , DATABASE 'app' , USER 'reader' , PASSWORD 'p''w' ) ; `,
		`CREATE PERSISTENT SECRET app_db (PASSWORD 'p''w', USER 'reader', DATABASE 'app', PORT 6543, HOST 'db.example.com', TYPE postgres)`,
		"-- register\nCREATE SECRET app_db (TYPE postgres, /* c */ HOST 'db.example.com', PORT 6543, DATABASE 'app', USER 'reader', PASSWORD 'p''w') /* a /* b */ c */ -- tail",
		"CREATE SECRET app_db (TYPE postgres, -- one\rHOST 'db.example.com', PORT 6543, DATABASE 'app', USER 'reader', PASSWORD 'p''w')",
	} {
		name, got, err := ParseCreateSecret(stmt)
		if err != nil {
			t.Fatalf("ParseCreateSecret(%q): %v", stmt, err)
		}
		if !strings.EqualFold(name, "app_db") || got != want {
			t.Fatalf("ParseCreateSecret(%q) = %q %+v, want app_db %+v", stmt, name, got, want)
		}
	}
}

func TestParseCreateSecretDefaultsPortAndKeepsSSLMode(t *testing.T) {
	_, got, err := ParseCreateSecret(`CREATE SECRET s (TYPE postgres, HOST 'h', DATABASE 'd', USER 'u', PASSWORD '', SSLMODE 'Require')`)
	if err != nil {
		t.Fatal(err)
	}
	if got.Port != 5432 || got.SSLMode != "require" {
		t.Fatalf("got %+v, want port 5432 and sslmode require", got)
	}
}

// A statement this parser accepts drives an ATTACH that runs before the
// lockdown. Anything that could carry more than the listed parameters must be
// refused, and the refusal must not echo a value.
func TestParseCreateSecretRefusesEverythingElse(t *testing.T) {
	const password = "hunter2secret"
	for name, stmt := range map[string]string{
		"not postgres":        `CREATE SECRET s (TYPE s3, KEY_ID 'a', SECRET '` + password + `')`,
		"no type":             `CREATE SECRET s (HOST 'h', DATABASE 'd', USER 'u', PASSWORD '` + password + `')`,
		"unknown parameter":   `CREATE SECRET s (TYPE postgres, HOST 'h', DATABASE 'd', USER 'u', PASSWORD '` + password + `', PASSFILE '/etc/passwd')`,
		"trailing statement":  `CREATE SECRET s (TYPE postgres, HOST 'h', DATABASE 'd', USER 'u', PASSWORD '` + password + `'); ATTACH 'x' AS y`,
		"expression value":    `CREATE SECRET s (TYPE postgres, HOST 'h' || 'x', DATABASE 'd', USER 'u', PASSWORD '` + password + `')`,
		"function value":      `CREATE SECRET s (TYPE postgres, HOST getenv('X'), DATABASE 'd', USER 'u', PASSWORD '` + password + `')`,
		"dollar quoted value": `CREATE SECRET s (TYPE postgres, HOST $$h$$, DATABASE 'd', USER 'u', PASSWORD '` + password + `')`,
		"escape string value": `CREATE SECRET s (TYPE postgres, HOST E'h', DATABASE 'd', USER 'u', PASSWORD '` + password + `')`,
		"open block comment":  `CREATE SECRET s (TYPE postgres, /* x HOST 'h', DATABASE 'd', USER 'u', PASSWORD '` + password + `')`,
		"duplicate parameter": `CREATE SECRET s (TYPE postgres, HOST 'h', HOST 'i', DATABASE 'd', USER 'u', PASSWORD '` + password + `')`,
		"host with options":   `CREATE SECRET s (TYPE postgres, HOST 'h options=-c', DATABASE 'd', USER 'u', PASSWORD '` + password + `')`,
		"host is a socket":    `CREATE SECRET s (TYPE postgres, HOST '/var/run/postgresql', DATABASE 'd', USER 'u', PASSWORD '` + password + `')`,
		"host list":           `CREATE SECRET s (TYPE postgres, HOST 'a,b', DATABASE 'd', USER 'u', PASSWORD '` + password + `')`,
		"bad port":            `CREATE SECRET s (TYPE postgres, HOST 'h', PORT 70000, DATABASE 'd', USER 'u', PASSWORD '` + password + `')`,
		"bad sslmode":         `CREATE SECRET s (TYPE postgres, HOST 'h', DATABASE 'd', USER 'u', PASSWORD '` + password + `', SSLMODE 'x sslrootcert=/etc/passwd')`,
		"unnamed":             `CREATE SECRET (TYPE postgres, HOST 'h', DATABASE 'd', USER 'u', PASSWORD '` + password + `')`,
		"storage clause":      `CREATE SECRET s IN local_file (TYPE postgres, HOST 'h', DATABASE 'd', USER 'u', PASSWORD '` + password + `')`,
		"missing host":        `CREATE SECRET s (TYPE postgres, DATABASE 'd', USER 'u', PASSWORD '` + password + `')`,
		"not create secret":   `DROP SECRET s`,
		"unterminated string": `CREATE SECRET s (TYPE postgres, HOST 'h, DATABASE 'd', USER 'u', PASSWORD '` + password,
	} {
		_, _, err := ParseCreateSecret(stmt)
		if err == nil {
			t.Errorf("%s: ParseCreateSecret accepted %q", name, stmt)
			continue
		}
		if strings.Contains(err.Error(), password) {
			t.Errorf("%s: error echoes the password: %v", name, err)
		}
	}
}

func TestFingerprintTracksEveryParameter(t *testing.T) {
	base := Params{Host: "h", Port: 5432, Database: "d", User: "u", Password: "p"}
	variants := []Params{base, base, base, base, base, base}
	variants[0].Host = "h2"
	variants[1].Port = 5433
	variants[2].Database = "d2"
	variants[3].User = "u2"
	variants[4].Password = "p2"
	variants[5].SSLMode = "require"
	seen := map[string]struct{}{base.Fingerprint(): {}}
	for _, v := range variants {
		fp := v.Fingerprint()
		if _, dup := seen[fp]; dup {
			t.Fatalf("fingerprint collision for %+v", v)
		}
		seen[fp] = struct{}{}
	}
	// Field boundaries must be part of the hash.
	a := Params{Host: "ab", Database: "c"}
	b := Params{Host: "a", Database: "bc"}
	if a.Fingerprint() == b.Fingerprint() {
		t.Fatal("fingerprint ignores field boundaries")
	}
}

type fakeResolver map[string][]string

func (f fakeResolver) LookupNetIP(_ context.Context, _ string, host string) ([]netip.Addr, error) {
	var out []netip.Addr
	for _, a := range f[host] {
		out = append(out, netip.MustParseAddr(a))
	}
	return out, nil
}

func TestResolveHostRefusesNonPublicDestinations(t *testing.T) {
	resolver := fakeResolver{
		"public.example.com":   {"2600:1f18::1", "52.1.2.3"},
		"internal.example.com": {"10.62.1.5"},
		"mixed.example.com":    {"52.1.2.3", "10.62.1.5"},
		"empty.example.com":    {},
		"mapped.example.com":   {"::ffff:10.0.0.1"},
	}
	got, err := ResolveHost(context.Background(), resolver, "public.example.com", nil)
	if err != nil || got != "52.1.2.3" {
		t.Fatalf("public host: got %q, %v; want 52.1.2.3 (IPv4 preferred)", got, err)
	}
	for _, host := range []string{
		"internal.example.com", "mixed.example.com", "empty.example.com", "mapped.example.com",
		"127.0.0.1", "10.0.0.8", "172.20.0.1", "192.168.1.1", "169.254.169.254", "100.64.0.1",
		"0.0.0.0", "::1", "fd00:ec2::254", "fe80::1",
	} {
		if addr, err := ResolveHost(context.Background(), resolver, host, nil); err == nil {
			t.Errorf("ResolveHost(%q) = %q, want a refusal", host, addr)
		}
	}
	// The operator can accept a named private range for one rule.
	got, err = ResolveHost(context.Background(), resolver, "internal.example.com", []string{"10.62.0.0/16"})
	if err != nil || got != "10.62.1.5" {
		t.Fatalf("allowed private range: got %q, %v", got, err)
	}
	if _, err := ResolveHost(context.Background(), resolver, "172.20.0.1", []string{"10.62.0.0/16"}); err == nil {
		t.Fatal("an allowed range must not admit addresses outside it")
	}
}

func TestParseRules(t *testing.T) {
	rules, err := ParseRules(`[{"org":"o1","user":"u","secret":"s","catalog":"db","allowed_cidrs":["10.0.0.0/8"]}]`)
	if err != nil || len(rules) != 1 {
		t.Fatalf("ParseRules: %v %v", rules, err)
	}
	if _, ok := MatchSecret(rules, "o1", "u", "S"); !ok {
		t.Fatal("secret names must match case-insensitively")
	}
	if _, ok := MatchSecret(rules, "o1", "other", "s"); ok {
		t.Fatal("a rule must not match another user")
	}
	if _, ok := MatchSecret(rules, "o2", "u", "s"); ok {
		t.Fatal("a rule must not match another org")
	}
	if r, _ := ParseRules("  "); r != nil {
		t.Fatal("empty value must yield no rules")
	}
	for name, raw := range map[string]string{
		"not json":         `nope`,
		"unknown field":    `[{"org":"o","user":"u","secret":"s","catalog":"db","allow_private":true}]`,
		"missing catalog":  `[{"org":"o","user":"u","secret":"s"}]`,
		"reserved catalog": `[{"org":"o","user":"u","secret":"s","catalog":"ducklake"}]`,
		"internal prefix":  `[{"org":"o","user":"u","secret":"s","catalog":"__ducklake_metadata_x"}]`,
		"quoted catalog":   `[{"org":"o","user":"u","secret":"s","catalog":"d\"b"}]`,
		"bad cidr":         `[{"org":"o","user":"u","secret":"s","catalog":"db","allowed_cidrs":["10.0.0.0"]}]`,
		"duplicate":        `[{"org":"o","user":"u","secret":"s","catalog":"db"},{"org":"o","user":"v","secret":"t","catalog":"DB"}]`,
	} {
		if _, err := ParseRules(raw); err == nil {
			t.Errorf("%s: ParseRules accepted %s", name, raw)
		}
	}
}

func TestGeneratedSQLQuotesValues(t *testing.T) {
	c := Catalog{Name: `d"b`, HostAddr: "52.1.2.3", Params: Params{Host: "h", Port: 5432, Database: "d'x", User: "u", Password: "p'); DROP", SSLMode: "require"}}
	secret := c.SecretSQL("duckgres_federation_0")
	if !strings.Contains(secret, `PASSWORD 'p''); DROP'`) || !strings.Contains(secret, `DATABASE 'd''x'`) {
		t.Fatalf("secret SQL does not escape literals: %s", secret)
	}
	attach, err := c.AttachSQL("duckgres_federation_0")
	if err != nil {
		t.Fatal(err)
	}
	want := `ATTACH 'hostaddr=52.1.2.3 connect_timeout=10 sslmode=require' AS "d""b" (TYPE postgres, SECRET "duckgres_federation_0", READ_ONLY)`
	if attach != want {
		t.Fatalf("attach SQL:\n got %s\nwant %s", attach, want)
	}
	c.HostAddr = "52.1.2.3 host=evil"
	if _, err := c.AttachSQL("s"); err == nil {
		t.Fatal("AttachSQL accepted a hostaddr that is not an address")
	}
}
