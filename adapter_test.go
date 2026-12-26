package spanneradapter

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"testing"

	"cloud.google.com/go/spanner"
	dbv1 "cloud.google.com/go/spanner/admin/database/apiv1"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	instancev1 "cloud.google.com/go/spanner/admin/instance/apiv1"
	"cloud.google.com/go/spanner/admin/instance/apiv1/instancepb"
	"github.com/casbin/casbin/v3"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	testProject  = "projects/test-project"
	testInstance = "test-instance"
	testParent   = testProject + "/instances/" + testInstance
)

func testLogger() *log.Logger {
	return log.New(io.Discard, "", 0)
}

func assertPolicies(t *testing.T, got, want [][]string) {
	t.Helper()

	if len(got) != len(want) {
		t.Fatalf("policy count mismatch: got %d (%v), want %d (%v)", len(got), got, len(want), want)
	}

	wantSet := make(map[string]int, len(want))
	for _, rule := range want {
		wantSet[strings.Join(rule, "\x00")]++
	}

	for _, rule := range got {
		key := strings.Join(rule, "\x00")
		if wantSet[key] == 0 {
			t.Fatalf("unexpected policy rule: got %v, want %v", got, want)
		}

		wantSet[key]--
	}
}

func assertEnforcerPolicies(t *testing.T, e *casbin.Enforcer, want [][]string) {
	t.Helper()
	got, err := e.GetPolicy()
	if err != nil {
		t.Fatalf("GetPolicy failed: %v", err)
	}

	assertPolicies(t, got, want)
}

func assertEnforcerGroupingPolicies(t *testing.T, e *casbin.Enforcer, want [][]string) {
	t.Helper()
	got, err := e.GetGroupingPolicy()
	if err != nil {
		t.Fatalf("GetGroupingPolicy failed: %v", err)
	}

	assertPolicies(t, got, want)
}

func setupEmulatorDB(t *testing.T, dbName string) string {
	t.Helper()

	if os.Getenv("SPANNER_EMULATOR_HOST") == "" {
		t.Skip("SPANNER_EMULATOR_HOST is not set")
	}

	ctx := context.Background()
	instClient, err := instancev1.NewInstanceAdminClient(ctx)
	if err != nil {
		t.Fatalf("NewInstanceAdminClient failed: %v", err)
	}
	defer func() { _ = instClient.Close() }()

	op, err := instClient.CreateInstance(ctx, &instancepb.CreateInstanceRequest{
		Parent:     testProject,
		InstanceId: testInstance,
		Instance: &instancepb.Instance{
			Config:      testProject + "/instanceConfigs/emulator-config",
			DisplayName: "Test Instance",
			NodeCount:   1,
		},
	})
	if err != nil {
		if status.Code(err) != codes.AlreadyExists {
			t.Fatalf("CreateInstance failed: %v", err)
		}
	} else if _, err := op.Wait(ctx); err != nil {
		if status.Code(err) != codes.AlreadyExists {
			t.Fatalf("CreateInstance wait failed: %v", err)
		}
	}

	dbPath := testParent + "/databases/" + dbName
	adminClient, err := dbv1.NewDatabaseAdminClient(ctx)
	if err != nil {
		t.Fatalf("NewDatabaseAdminClient failed: %v", err)
	}

	// Best effort drop before test in case a previous run left the DB behind.
	_ = adminClient.DropDatabase(ctx, &databasepb.DropDatabaseRequest{Database: dbPath})
	if err := adminClient.Close(); err != nil {
		t.Fatalf("adminClient.Close failed: %v", err)
	}

	t.Cleanup(func() {
		cleanupClient, err := dbv1.NewDatabaseAdminClient(context.Background())
		if err != nil {
			t.Errorf("cleanup NewDatabaseAdminClient failed: %v", err)
			return
		}
		defer func() { _ = cleanupClient.Close() }()

		err = cleanupClient.DropDatabase(context.Background(), &databasepb.DropDatabaseRequest{Database: dbPath})
		if err != nil && status.Code(err) != codes.NotFound {
			t.Errorf("cleanup DropDatabase(%s) failed: %v", dbPath, err)
		}
	})

	return dbPath
}

func TestNewAdapterValidation(t *testing.T) {
	tests := []struct {
		name string
		db   string
	}{
		{name: "empty string", db: ""},
		{name: "plain string", db: "invalid"},
		{name: "missing db name", db: "projects/p/instances/i/databases/"},
		{name: "short prefix", db: "foo/databases/bar"},
		{name: "leading slash", db: "/databases/db"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a, err := NewAdapter(tc.db)
			if err == nil {
				_ = a.Close()
				t.Fatalf("NewAdapter(%q) succeeded, want error", tc.db)
			}
		})
	}
}

func TestOptions(t *testing.T) {
	var buf bytes.Buffer
	customLogger := log.New(&buf, "test: ", 0)

	a := &Adapter{}
	opts := []Option{
		WithTableName("my_rules"),
		WithSkipDatabaseCreation(true),
		WithSkipTableCreation(true),
		WithLogger(customLogger),
	}
	for _, opt := range opts {
		opt.Apply(a)
	}

	if a.table != "my_rules" {
		t.Errorf("table = %q, want %q", a.table, "my_rules")
	}
	if !a.skipDbCreate {
		t.Errorf("skipDbCreate = false, want true")
	}
	if !a.skipTableCreate {
		t.Errorf("skipTableCreate = false, want true")
	}
	if a.logger != customLogger {
		t.Errorf("logger pointer mismatch")
	}
}

func TestCasbinRuleToString(t *testing.T) {
	ns := func(s string) spanner.NullString {
		return spanner.NullString{StringVal: s, Valid: true}
	}

	tests := []struct {
		name string
		rule CasbinRule
		want string
	}{
		{
			name: "full rule",
			rule: CasbinRule{
				PType: ns("p"),
				V0:    ns("a"),
				V1:    ns("b"),
				V2:    ns("c"),
				V3:    ns("d"),
				V4:    ns("e"),
				V5:    ns("f"),
			},
			want: "p, a, b, c, d, e, f",
		},
		{
			name: "two fields",
			rule: CasbinRule{
				PType: ns("g"),
				V0:    ns("alice"),
				V1:    ns("data2_admin"),
			},
			want: "g, alice, data2_admin",
		},
		{
			name: "three fields",
			rule: CasbinRule{
				PType: ns("p"),
				V0:    ns("alice"),
				V1:    ns("data1"),
				V2:    ns("read"),
			},
			want: "p, alice, data1, read",
		},
		{
			name: "four fields",
			rule: CasbinRule{
				PType: ns("p"),
				V0:    ns("alice"),
				V1:    ns("domain1"),
				V2:    ns("data1"),
				V3:    ns("read"),
			},
			want: "p, alice, domain1, data1, read",
		},
		{
			name: "null values ignored",
			rule: CasbinRule{
				PType: ns("p"),
				V0:    ns("alice"),
				V1:    spanner.NullString{Valid: false},
				V2:    ns("read"),
			},
			want: "p, alice, read",
		},
		{
			name: "invalid NullString with non-empty StringVal ignored",
			rule: CasbinRule{
				PType: ns("p"),
				V0:    ns("alice"),
				V1:    spanner.NullString{StringVal: "stale", Valid: false},
				V2:    ns("write"),
			},
			want: "p, alice, write",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.rule.ToString(); got != tc.want {
				t.Errorf("ToString() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestGenPolicyLine(t *testing.T) {
	a := &Adapter{logger: testLogger()}

	tests := []struct {
		name  string
		ptype string
		rule  []string
		want  []spanner.NullString
	}{
		{
			name:  "zero elements",
			ptype: "p",
			rule:  nil,
			want:  make([]spanner.NullString, 6),
		},
		{
			name:  "two elements",
			ptype: "g",
			rule:  []string{"alice", "admin"},
			want: []spanner.NullString{
				{StringVal: "alice", Valid: true},
				{StringVal: "admin", Valid: true},
				{}, {}, {}, {},
			},
		},
		{
			name:  "three elements",
			ptype: "p",
			rule:  []string{"alice", "data1", "read"},
			want: []spanner.NullString{
				{StringVal: "alice", Valid: true},
				{StringVal: "data1", Valid: true},
				{StringVal: "read", Valid: true},
				{}, {}, {},
			},
		},
		{
			name:  "six elements",
			ptype: "p",
			rule:  []string{"0", "1", "2", "3", "4", "5"},
			want: []spanner.NullString{
				{StringVal: "0", Valid: true},
				{StringVal: "1", Valid: true},
				{StringVal: "2", Valid: true},
				{StringVal: "3", Valid: true},
				{StringVal: "4", Valid: true},
				{StringVal: "5", Valid: true},
			},
		},
		{
			name:  "more than six elements truncates",
			ptype: "p",
			rule:  []string{"0", "1", "2", "3", "4", "5", "6"},
			want: []spanner.NullString{
				{StringVal: "0", Valid: true},
				{StringVal: "1", Valid: true},
				{StringVal: "2", Valid: true},
				{StringVal: "3", Valid: true},
				{StringVal: "4", Valid: true},
				{StringVal: "5", Valid: true},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := a.genPolicyLine(tc.ptype, tc.rule)
			if !got.PType.Valid || got.PType.StringVal != tc.ptype {
				t.Errorf("PType = %+v, want {%q, true}", got.PType, tc.ptype)
			}

			fields := []spanner.NullString{got.V0, got.V1, got.V2, got.V3, got.V4, got.V5}
			for i, w := range tc.want {
				if fields[i] != w {
					t.Errorf("V%d = %+v, want %+v", i, fields[i], w)
				}
			}
		})
	}
}

func TestCreateTableSql(t *testing.T) {
	tests := []struct {
		name  string
		table string
		want  string
	}{
		{
			name:  "default table",
			table: "casbin_rule",
			want:  "create table casbin_rule (ptype string(MAX), v0 string(MAX), v1 string(MAX), v2 string(MAX), v3 string(MAX), v4 string(MAX), v5 string(MAX)) primary key (ptype, v0, v1, v2, v3, v4, v5)",
		},
		{
			name:  "custom table",
			table: "custom_rules",
			want:  "create table custom_rules (ptype string(MAX), v0 string(MAX), v1 string(MAX), v2 string(MAX), v3 string(MAX), v4 string(MAX), v5 string(MAX)) primary key (ptype, v0, v1, v2, v3, v4, v5)",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a := &Adapter{table: tc.table}
			if got := a.createTableSql(); got != tc.want {
				t.Errorf("createTableSql() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestSaveAndLoadPolicy(t *testing.T) {
	dbPath := setupEmulatorDB(t, "test-save-load")

	fileEnforcer, err := casbin.NewEnforcer("examples/rbac_model.conf", "examples/rbac_policy.csv")
	if err != nil {
		t.Fatalf("NewEnforcer(file) failed: %v", err)
	}

	a, err := NewAdapter(dbPath, WithLogger(testLogger()))
	if err != nil {
		t.Fatalf("NewAdapter failed: %v", err)
	}
	defer func() { _ = a.Close() }()

	if err := a.SavePolicy(fileEnforcer.GetModel()); err != nil {
		t.Fatalf("SavePolicy failed: %v", err)
	}

	e, err := casbin.NewEnforcer("examples/rbac_model.conf", a)
	if err != nil {
		t.Fatalf("NewEnforcer(spanner) failed: %v", err)
	}

	assertEnforcerPolicies(t, e, [][]string{
		{"alice", "data1", "read"},
		{"bob", "data2", "write"},
		{"data2_admin", "data2", "read"},
		{"data2_admin", "data2", "write"},
	})
	assertEnforcerGroupingPolicies(t, e, [][]string{
		{"alice", "data2_admin"},
	})

	ok, err := e.Enforce("alice", "data2", "read")
	if err != nil {
		t.Fatalf("Enforce failed: %v", err)
	}
	if !ok {
		t.Fatalf("expected alice to read data2 via data2_admin role")
	}

	ok, err = e.Enforce("bob", "data1", "read")
	if err != nil {
		t.Fatalf("Enforce failed: %v", err)
	}
	if ok {
		t.Fatalf("expected bob not to read data1")
	}
}

func TestAutoSave(t *testing.T) {
	dbPath := setupEmulatorDB(t, "test-autosave")

	fileEnforcer, err := casbin.NewEnforcer("examples/rbac_model.conf", "examples/rbac_policy.csv")
	if err != nil {
		t.Fatalf("NewEnforcer(file) failed: %v", err)
	}

	a, err := NewAdapter(dbPath, WithLogger(testLogger()))
	if err != nil {
		t.Fatalf("NewAdapter failed: %v", err)
	}
	defer func() { _ = a.Close() }()

	if err := a.SavePolicy(fileEnforcer.GetModel()); err != nil {
		t.Fatalf("SavePolicy failed: %v", err)
	}

	e, err := casbin.NewEnforcer("examples/rbac_model.conf", a)
	if err != nil {
		t.Fatalf("NewEnforcer(spanner) failed: %v", err)
	}

	basePolicies := [][]string{
		{"alice", "data1", "read"},
		{"bob", "data2", "write"},
		{"data2_admin", "data2", "read"},
		{"data2_admin", "data2", "write"},
	}

	// AutoSave disabled: mutation stays in memory only.
	e.EnableAutoSave(false)
	if _, err := e.AddPolicy("alice", "data1", "write"); err != nil {
		t.Fatalf("AddPolicy (autosave off) failed: %v", err)
	}
	if err := e.LoadPolicy(); err != nil {
		t.Fatalf("LoadPolicy failed: %v", err)
	}
	assertEnforcerPolicies(t, e, basePolicies)

	// AutoSave enabled: AddPolicy persists.
	e.EnableAutoSave(true)
	if _, err := e.AddPolicy("alice", "data1", "write"); err != nil {
		t.Fatalf("AddPolicy (autosave on) failed: %v", err)
	}
	if err := e.LoadPolicy(); err != nil {
		t.Fatalf("LoadPolicy failed: %v", err)
	}
	assertEnforcerPolicies(t, e, [][]string{
		{"alice", "data1", "read"},
		{"bob", "data2", "write"},
		{"data2_admin", "data2", "read"},
		{"data2_admin", "data2", "write"},
		{"alice", "data1", "write"},
	})

	// RemovePolicy removes exact rule.
	if _, err := e.RemovePolicy("alice", "data1", "write"); err != nil {
		t.Fatalf("RemovePolicy failed: %v", err)
	}
	if err := e.LoadPolicy(); err != nil {
		t.Fatalf("LoadPolicy failed: %v", err)
	}
	assertEnforcerPolicies(t, e, basePolicies)

	// RemoveFilteredPolicy at fieldIndex = 0.
	if _, err := e.RemoveFilteredPolicy(0, "data2_admin"); err != nil {
		t.Fatalf("RemoveFilteredPolicy(0) failed: %v", err)
	}
	if err := e.LoadPolicy(); err != nil {
		t.Fatalf("LoadPolicy failed: %v", err)
	}
	assertEnforcerPolicies(t, e, [][]string{
		{"alice", "data1", "read"},
		{"bob", "data2", "write"},
	})

	// RemoveFilteredPolicy at fieldIndex = 1.
	if _, err := e.RemoveFilteredPolicy(1, "data2"); err != nil {
		t.Fatalf("RemoveFilteredPolicy(1) failed: %v", err)
	}
	if err := e.LoadPolicy(); err != nil {
		t.Fatalf("LoadPolicy failed: %v", err)
	}
	assertEnforcerPolicies(t, e, [][]string{
		{"alice", "data1", "read"},
	})
}

func TestRemovePolicyNullAndEmptyStrings(t *testing.T) {
	dbPath := setupEmulatorDB(t, "test-null-empty")

	a, err := NewAdapter(dbPath, WithLogger(testLogger()))
	if err != nil {
		t.Fatalf("NewAdapter failed: %v", err)
	}
	defer func() { _ = a.Close() }()

	ctx := context.Background()
	client, err := spanner.NewClient(ctx, dbPath)
	if err != nil {
		t.Fatalf("spanner.NewClient failed: %v", err)
	}
	defer client.Close()

	cols := []string{"ptype", "v0", "v1", "v2", "v3", "v4", "v5"}
	_, err = client.Apply(ctx, []*spanner.Mutation{
		// Legacy format: empty strings for unused columns.
		spanner.Insert("casbin_rule", cols, []any{"p", "alice", "data1", "read", "", "", ""}),
		// Current format: NULL for unused columns.
		spanner.Insert("casbin_rule", cols, []any{
			"p", "alice", "data1", "read",
			spanner.NullString{}, spanner.NullString{}, spanner.NullString{},
		}),
	})
	if err != nil {
		t.Fatalf("Apply failed: %v", err)
	}

	if err := a.RemovePolicy("p", "p", []string{"alice", "data1", "read"}); err != nil {
		t.Fatalf("RemovePolicy failed: %v", err)
	}

	iter := client.Single().Query(ctx, spanner.Statement{SQL: "select count(*) from casbin_rule"})
	defer iter.Stop()
	row, err := iter.Next()
	if err == iterator.Done {
		t.Fatalf("expected count row")
	}
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}

	var count int64
	if err := row.Columns(&count); err != nil {
		t.Fatalf("Columns failed: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected 0 remaining rows after RemovePolicy, got %d", count)
	}
}

func TestCustomTableAndExternalClients(t *testing.T) {
	dbName := "test-custom-table"
	dbPath := setupEmulatorDB(t, dbName)
	tableName := "custom_rules"
	ctx := context.Background()

	adminClient, err := dbv1.NewDatabaseAdminClient(ctx)
	if err != nil {
		t.Fatalf("NewDatabaseAdminClient failed: %v", err)
	}
	defer func() { _ = adminClient.Close() }()

	createDDL := fmt.Sprintf(
		"create table %s (ptype string(MAX), v0 string(MAX), v1 string(MAX), v2 string(MAX), v3 string(MAX), v4 string(MAX), v5 string(MAX)) primary key (ptype, v0, v1, v2, v3, v4, v5)",
		tableName,
	)
	op, err := adminClient.CreateDatabase(ctx, &databasepb.CreateDatabaseRequest{
		Parent:          testParent,
		CreateStatement: fmt.Sprintf("CREATE DATABASE `%s`", dbName),
		ExtraStatements: []string{createDDL},
	})
	if err != nil {
		t.Fatalf("CreateDatabase failed: %v", err)
	}
	if _, err := op.Wait(ctx); err != nil {
		t.Fatalf("CreateDatabase wait failed: %v", err)
	}

	spannerClient, err := spanner.NewClient(ctx, dbPath)
	if err != nil {
		t.Fatalf("spanner.NewClient failed: %v", err)
	}
	defer spannerClient.Close()

	a, err := NewAdapter(
		dbPath,
		WithTableName(tableName),
		WithSkipDatabaseCreation(true),
		WithSkipTableCreation(true),
		WithDatabaseAdminClient(adminClient),
		WithSpannerClient(spannerClient),
		WithLogger(testLogger()),
	)
	if err != nil {
		t.Fatalf("NewAdapter failed: %v", err)
	}

	if err := a.AddPolicy("p", "p", []string{"carol", "data3", "read"}); err != nil {
		t.Fatalf("AddPolicy failed: %v", err)
	}

	if err := a.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Verify Close() did not close caller-provided clients.
	if _, err := adminClient.GetDatabase(ctx, &databasepb.GetDatabaseRequest{Name: dbPath}); err != nil {
		t.Fatalf("expected external adminClient to remain usable after Close(): %v", err)
	}

	iter := spannerClient.Single().Query(ctx, spanner.Statement{
		SQL: fmt.Sprintf("select count(*) from %s", tableName),
	})
	defer iter.Stop()
	row, err := iter.Next()
	if err != nil {
		t.Fatalf("expected external spannerClient to remain usable after Close(): %v", err)
	}

	var count int64
	if err := row.Columns(&count); err != nil {
		t.Fatalf("Columns failed: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected 1 row in %s, got %d", tableName, count)
	}
}

func TestSavePolicyEmptyAndReopen(t *testing.T) {
	dbPath := setupEmulatorDB(t, "test-empty-reopen")

	a1, err := NewAdapter(dbPath, WithLogger(testLogger()))
	if err != nil {
		t.Fatalf("NewAdapter (first) failed: %v", err)
	}
	defer func() { _ = a1.Close() }()

	e1, err := casbin.NewEnforcer("examples/rbac_model.conf", a1)
	if err != nil {
		t.Fatalf("NewEnforcer failed: %v", err)
	}

	// Saving an empty model should succeed without attempting an empty Apply.
	if err := a1.SavePolicy(e1.GetModel()); err != nil {
		t.Fatalf("SavePolicy(empty) failed: %v", err)
	}
	if err := e1.LoadPolicy(); err != nil {
		t.Fatalf("LoadPolicy failed: %v", err)
	}
	assertEnforcerPolicies(t, e1, [][]string{})

	// Reopening an existing DB and table without skip flags should be idempotent.
	a2, err := NewAdapter(dbPath, WithLogger(testLogger()))
	if err != nil {
		t.Fatalf("NewAdapter (reopen) failed: %v", err)
	}
	defer func() { _ = a2.Close() }()

	e2, err := casbin.NewEnforcer("examples/rbac_model.conf", a2)
	if err != nil {
		t.Fatalf("NewEnforcer (reopen) failed: %v", err)
	}
	assertEnforcerPolicies(t, e2, [][]string{})
}
