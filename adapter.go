package spanneradapter

import (
	"context"
	"fmt"
	"log"
	"os"
	"regexp"
	"runtime"
	"strings"

	"cloud.google.com/go/spanner"
	dbv1 "cloud.google.com/go/spanner/admin/database/apiv1"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	"github.com/casbin/casbin/v3/model"
	"github.com/casbin/casbin/v3/persist"
	"google.golang.org/api/iterator"
)

var (
	_            persist.Adapter = (*Adapter)(nil)
	dbNameRegexp                 = regexp.MustCompile("^(projects/[^/]+/instances/[^/]+)/databases/([^/]+)$")
)

type Option interface {
	Apply(*Adapter)
}

type withTableName string

func (w withTableName) Apply(a *Adapter) { a.table = string(w) }

// WithTableName sets adapter's internal table name. Default is 'casbin_rule'.
func WithTableName(v string) Option { return withTableName(v) }

type withSkipDatabaseCreation bool

func (w withSkipDatabaseCreation) Apply(a *Adapter) { a.skipDbCreate = bool(w) }

// WithSkipDatabaseCreation allows caller to skip the database creation.
func WithSkipDatabaseCreation(v bool) Option { return withSkipDatabaseCreation(v) }

type withSkipTableCreation bool

func (w withSkipTableCreation) Apply(a *Adapter) { a.skipTableCreate = bool(w) }

// WithSkipTableCreation allows caller to skip the table creation.
func WithSkipTableCreation(v bool) Option { return withSkipTableCreation(v) }

type withDatabaseAdminClient struct{ c *dbv1.DatabaseAdminClient }

func (w withDatabaseAdminClient) Apply(a *Adapter) { a.admin = w.c }

// WithDatabaseAdminClient sets the adapter's database client. If not provided, an internal client is
// created using the environment's default credentials.
func WithDatabaseAdminClient(c *dbv1.DatabaseAdminClient) Option { return withDatabaseAdminClient{c} }

type withSpannerClient struct{ c *spanner.Client }

func (w withSpannerClient) Apply(a *Adapter) { a.client = w.c }

// WithSpannerClient sets the adapter's Spanner client. If not provided, an
// internal client is created using the environment's default credentials.
func WithSpannerClient(c *spanner.Client) Option { return withSpannerClient{c} }

type withLogger struct{ l *log.Logger }

func (w withLogger) Apply(a *Adapter) { a.logger = w.l }

// WithLogger sets the adapter's logger object.
func WithLogger(v *log.Logger) Option { return withLogger{v} }

// Adapter represents a Cloud Spanner-based adapter for policy storage.
type Adapter struct {
	database        string
	table           string
	skipDbCreate    bool
	skipTableCreate bool
	admin           *dbv1.DatabaseAdminClient
	client          *spanner.Client
	internalAdmin   bool // close 'admin' only when internal
	internalClient  bool // close 'client' only when internal
	logger          *log.Logger
}

// NewAdapter creates an Adapter instance. Use the "projects/{project}/instances/{instance}/databases/{db}"
// format for 'db'. Instance creation is not supported. If database creation is not skipped, it will attempt
// to create the database. If table creation is not skipped, it will attempt to create the table as well.
func NewAdapter(db string, opts ...Option) (*Adapter, error) {
	if db == "" {
		return nil, fmt.Errorf("database cannot be empty")
	}

	matches := dbNameRegexp.FindStringSubmatch(db)
	if len(matches) != 3 {
		return nil, fmt.Errorf("invalid database format: %v", db)
	}

	a := &Adapter{database: db}
	for _, opt := range opts {
		opt.Apply(a)
	}

	if a.table == "" {
		a.table = "casbin_rule"
	}

	if a.logger == nil {
		prefix := "[casbin-spanner-adapter] "
		a.logger = log.New(os.Stdout, prefix, log.LstdFlags)
	}

	var err error
	ctx := context.Background()
	if a.admin == nil {
		a.internalAdmin = true
		a.admin, err = dbv1.NewDatabaseAdminClient(ctx)
		if err != nil {
			return nil, err
		}
	}

	if a.client == nil {
		a.internalClient = true
		a.client, err = spanner.NewClient(ctx, a.database)
		if err != nil {
			_ = a.Close()
			return nil, err
		}
	}

	if err = func() error { // create db if needed
		if a.skipDbCreate {
			return nil
		}

		_, err := a.admin.GetDatabase(ctx, &databasepb.GetDatabaseRequest{Name: a.database})
		if err != nil {
			op, err := a.admin.CreateDatabase(ctx, &databasepb.CreateDatabaseRequest{
				Parent:          matches[1],
				CreateStatement: fmt.Sprintf("CREATE DATABASE `%s`", matches[2]),
			})
			if err != nil {
				return err
			}

			if _, err := op.Wait(ctx); err != nil {
				return err
			}
		}

		return nil
	}(); err != nil {
		_ = a.Close()
		return nil, err
	}

	tableExists := func() (bool, error) {
		var q strings.Builder
		fmt.Fprintf(&q, "select t.table_name ")
		fmt.Fprintf(&q, "from information_schema.tables as t ")
		fmt.Fprintf(&q, "where t.table_catalog = '' ")
		fmt.Fprintf(&q, "and t.table_schema = '' ")
		fmt.Fprintf(&q, "and t.table_name = @name")

		stmt := spanner.Statement{
			SQL:    q.String(),
			Params: map[string]any{"name": a.table},
		}

		var found bool
		iter := a.client.Single().Query(ctx, stmt)
		defer iter.Stop()
		for {
			row, err := iter.Next()
			if err == iterator.Done {
				break
			}

			if err != nil {
				return false, err
			}

			var tbl string
			if err := row.Columns(&tbl); err != nil {
				return false, err
			}

			if tbl == a.table {
				found = true
			}
		}

		return found, nil
	}

	if err = func() error { // create table if needed
		if a.skipTableCreate {
			return nil
		}

		exists, err := tableExists()
		if err != nil {
			return err
		}

		if exists {
			return nil
		}

		op, err := a.admin.UpdateDatabaseDdl(ctx, &databasepb.UpdateDatabaseDdlRequest{
			Database:   a.database,
			Statements: []string{a.createTableSql()},
		})
		if err != nil {
			return err
		}

		return op.Wait(ctx)
	}(); err != nil {
		_ = a.Close()
		return nil, err
	}

	// Call this destructor when adapter is released.
	runtime.SetFinalizer(a, func(adapter *Adapter) {
		_ = adapter.Close()
	})

	return a, nil
}

// Close releases any internally created Spanner clients. It is safe to call Close multiple times.
// Caller-provided clients supplied via WithSpannerClient or WithDatabaseAdminClient are not closed.
func (a *Adapter) Close() error {
	runtime.SetFinalizer(a, nil)

	if a.client != nil && a.internalClient {
		a.client.Close()
		a.client = nil
	}

	if a.admin != nil && a.internalAdmin {
		err := a.admin.Close()
		a.admin = nil
		return err
	}

	return nil
}

// LoadPolicy loads policy from database. Implements casbin Adapter interface.
func (a *Adapter) LoadPolicy(cmodel model.Model) error {
	var casbinRules []CasbinRule
	stmt := spanner.Statement{
		SQL: fmt.Sprintf("select ptype, v0, v1, v2, v3, v4, v5 from %s", a.table),
	}
	iter := a.client.Single().Query(context.Background(), stmt)
	defer iter.Stop()
	for {
		row, err := iter.Next()
		if err == iterator.Done {
			break
		}

		if err != nil {
			return err
		}

		var v CasbinRule
		if err := row.ToStruct(&v); err != nil {
			return err
		}

		casbinRules = append(casbinRules, v)
	}

	for _, cr := range casbinRules {
		if err := persist.LoadPolicyLine(cr.ToString(), cmodel); err != nil {
			return err
		}
	}

	return nil
}

// SavePolicy saves policy to database. Implements casbin Adapter interface.
func (a *Adapter) SavePolicy(cmodel model.Model) error {
	if err := a.recreateTable(); err != nil {
		return err
	}

	var casbinRules []CasbinRule
	for ptype, ast := range cmodel["p"] {
		for _, rule := range ast.Policy {
			casbinRules = append(casbinRules, a.genPolicyLine(ptype, rule))
		}
	}

	for ptype, ast := range cmodel["g"] {
		for _, rule := range ast.Policy {
			casbinRules = append(casbinRules, a.genPolicyLine(ptype, rule))
		}
	}

	ctx := context.Background()
	cols := []string{"ptype", "v0", "v1", "v2", "v3", "v4", "v5"}
	limit := (20000 / len(cols)) - 3
	muts := make([]*spanner.Mutation, 0, min(len(casbinRules), limit))

	// Write in batches to stay within Spanner's per-commit mutation limits.
	for _, cr := range casbinRules {
		muts = append(muts, spanner.InsertOrUpdate(a.table, cols, []any{
			cr.PType, cr.V0, cr.V1, cr.V2, cr.V3, cr.V4, cr.V5,
		}))
		if len(muts) >= limit {
			if _, err := a.client.Apply(ctx, muts); err != nil {
				return err
			}

			muts = muts[:0]
		}
	}

	if len(muts) > 0 {
		if _, err := a.client.Apply(ctx, muts); err != nil {
			return err
		}
	}

	return nil
}

// AddPolicy adds a policy rule to the storage. Part of the auto-save feature.
func (a *Adapter) AddPolicy(sec string, ptype string, rule []string) error {
	casbinRule := a.genPolicyLine(ptype, rule)
	_, err := a.client.ReadWriteTransaction(context.Background(),
		func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
			var q strings.Builder
			fmt.Fprintf(&q, "insert %s ", a.table)
			fmt.Fprintf(&q, "(ptype, v0, v1, v2, v3, v4, v5) ")
			fmt.Fprintf(&q, "values (@ptype, @v0, @v1, @v2, @v3, @v4, @v5)")

			stmt := spanner.Statement{
				SQL: q.String(),
				Params: map[string]any{
					"ptype": casbinRule.PType,
					"v0":    casbinRule.V0,
					"v1":    casbinRule.V1,
					"v2":    casbinRule.V2,
					"v3":    casbinRule.V3,
					"v4":    casbinRule.V4,
					"v5":    casbinRule.V5,
				},
			}

			_, err := txn.Update(ctx, stmt)
			return err
		},
	)
	if err != nil {
		a.logger.Printf("Failed to add policy: %v", err)
	} else {
		a.logger.Printf("Successfully added policy: %v", casbinRule.ToString())
	}

	return err
}

// RemovePolicy removes a policy rule from the storage. Part of the auto-save feature.
func (a *Adapter) RemovePolicy(sec string, ptype string, rule []string) error {
	casbinRule := a.genPolicyLine(ptype, rule)
	_, err := a.client.ReadWriteTransaction(context.Background(),
		func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
			var q strings.Builder
			params := make(map[string]any)
			fmt.Fprintf(&q, "delete from %s ", a.table)
			if casbinRule.PType.Valid {
				fmt.Fprintf(&q, "where ptype = @ptype ")
				params["ptype"] = casbinRule.PType
			} else {
				fmt.Fprintf(&q, "where ptype is null ")
			}

			cols := []struct {
				name string
				val  spanner.NullString
			}{
				{name: "v0", val: casbinRule.V0},
				{name: "v1", val: casbinRule.V1},
				{name: "v2", val: casbinRule.V2},
				{name: "v3", val: casbinRule.V3},
				{name: "v4", val: casbinRule.V4},
				{name: "v5", val: casbinRule.V5},
			}

			for _, col := range cols {
				if col.val.Valid {
					fmt.Fprintf(&q, "and %s = @%s ", col.name, col.name)
					params[col.name] = col.val
				} else {
					fmt.Fprintf(&q, "and (%s is null or %s = '') ", col.name, col.name)
				}
			}

			stmt := spanner.Statement{
				SQL:    q.String(),
				Params: params,
			}
			a.logger.Printf("Delete statement: %v", stmt.SQL)
			r, err := txn.Update(ctx, stmt)
			a.logger.Printf("Deleted %v rows", r)
			return err
		},
	)
	if err != nil {
		a.logger.Printf("Failed to remove policy: %v", err)
	} else {
		a.logger.Printf("Successfully removed policy rule: %v", casbinRule.ToString())
	}

	return err
}

// RemoveFilteredPolicy removes policy rules that match the filter from the storage.
// Part of the auto-save feature.
func (a *Adapter) RemoveFilteredPolicy(sec string, ptype string, fieldIndex int, fieldValues ...string) error {
	var q strings.Builder
	fmt.Fprintf(&q, "delete from %s where ptype = @ptype", a.table)
	params := map[string]any{"ptype": ptype}

	for i := range 6 {
		if fieldIndex <= i && i < fieldIndex+len(fieldValues) {
			if val := fieldValues[i-fieldIndex]; val != "" {
				col := fmt.Sprintf("v%d", i)
				fmt.Fprintf(&q, " and %s = @%s", col, col)
				params[col] = val
			}
		}
	}

	_, err := a.client.ReadWriteTransaction(context.Background(),
		func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
			_, err := txn.Update(ctx, spanner.Statement{SQL: q.String(), Params: params})
			return err
		},
	)
	if err != nil {
		a.logger.Printf("Failed to remove filtered policy: %v", err)
	} else {
		a.logger.Printf("Successfully removed filtered policy: %v", params)
	}

	return err
}

func (a *Adapter) recreateTable() error {
	ctx := context.Background()
	op, err := a.admin.UpdateDatabaseDdl(ctx, &databasepb.UpdateDatabaseDdlRequest{
		Database: a.database,
		Statements: []string{
			fmt.Sprintf("DROP TABLE %s", a.table),
			a.createTableSql(),
		},
	})
	if err != nil {
		return err
	}

	return op.Wait(ctx)
}

func (a *Adapter) createTableSql() string {
	var q strings.Builder
	fmt.Fprintf(&q, "create table %s (", a.table)
	fmt.Fprintf(&q, "ptype string(MAX), ")
	fmt.Fprintf(&q, "v0 string(MAX), ")
	fmt.Fprintf(&q, "v1 string(MAX), ")
	fmt.Fprintf(&q, "v2 string(MAX), ")
	fmt.Fprintf(&q, "v3 string(MAX), ")
	fmt.Fprintf(&q, "v4 string(MAX), ")
	fmt.Fprintf(&q, "v5 string(MAX)) ")
	fmt.Fprintf(&q, "primary key (ptype, v0, v1, v2, v3, v4, v5)")
	return q.String()
}

func (a *Adapter) genPolicyLine(ptype string, rule []string) CasbinRule {
	line := CasbinRule{PType: spanner.NullString{StringVal: ptype, Valid: true}}
	l := len(rule)
	if l > 0 {
		line.V0 = spanner.NullString{StringVal: rule[0], Valid: true}
	}

	if l > 1 {
		line.V1 = spanner.NullString{StringVal: rule[1], Valid: true}
	}

	if l > 2 {
		line.V2 = spanner.NullString{StringVal: rule[2], Valid: true}
	}

	if l > 3 {
		line.V3 = spanner.NullString{StringVal: rule[3], Valid: true}
	}

	if l > 4 {
		line.V4 = spanner.NullString{StringVal: rule[4], Valid: true}
	}

	if l > 5 {
		line.V5 = spanner.NullString{StringVal: rule[5], Valid: true}
	}

	if a.logger != nil {
		a.logger.Printf("Generated policy line: %v", line.ToString())
	}

	return line
}

type CasbinRule struct {
	PType spanner.NullString `spanner:"ptype"`
	V0    spanner.NullString `spanner:"v0"`
	V1    spanner.NullString `spanner:"v1"`
	V2    spanner.NullString `spanner:"v2"`
	V3    spanner.NullString `spanner:"v3"`
	V4    spanner.NullString `spanner:"v4"`
	V5    spanner.NullString `spanner:"v5"`
}

func (c CasbinRule) ToString() string {
	var sb strings.Builder
	sep := ", "

	sb.WriteString(c.PType.StringVal)
	for _, v := range []spanner.NullString{c.V0, c.V1, c.V2, c.V3, c.V4, c.V5} {
		if v.Valid && len(v.StringVal) > 0 {
			sb.WriteString(sep)
			sb.WriteString(v.StringVal)
		}
	}

	return sb.String()
}
