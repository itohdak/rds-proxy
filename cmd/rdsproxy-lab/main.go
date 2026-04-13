package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	_ "github.com/lib/pq"
)

const defaultStatement = `
WITH recent_orders AS (
	SELECT
		o.id,
		o.customer_id,
		o.status,
		o.created_at,
		o.order_total_cents
	FROM lab_orders o
	WHERE o.tenant_id = $1
	  AND o.customer_id BETWEEN $2 AND $3
	  AND o.created_at >= $4
	ORDER BY o.created_at DESC
	LIMIT $5
)
SELECT
	ro.customer_id,
	count(*) AS order_count,
	sum(ro.order_total_cents) AS total_cents,
	coalesce(sum(oi.qty * oi.unit_price_cents), 0) AS item_total_cents,
	max(ro.created_at) AS last_order_at
FROM recent_orders ro
JOIN lab_customers c
  ON c.tenant_id = $1
 AND c.id = ro.customer_id
JOIN lab_order_items oi
  ON oi.tenant_id = $1
 AND oi.order_id = ro.id
WHERE c.tier >= $6
GROUP BY ro.customer_id
ORDER BY total_cents DESC, last_order_at DESC
LIMIT $7`

const schemaSQL = `
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

CREATE TABLE IF NOT EXISTS lab_tenants (
	id BIGINT PRIMARY KEY,
	name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lab_customers (
	id BIGSERIAL PRIMARY KEY,
	tenant_id BIGINT NOT NULL REFERENCES lab_tenants(id),
	external_ref TEXT NOT NULL,
	tier SMALLINT NOT NULL,
	created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
	UNIQUE (tenant_id, external_ref)
);

CREATE TABLE IF NOT EXISTS lab_orders (
	id BIGSERIAL PRIMARY KEY,
	tenant_id BIGINT NOT NULL REFERENCES lab_tenants(id),
	customer_id BIGINT NOT NULL REFERENCES lab_customers(id),
	status SMALLINT NOT NULL,
	created_at TIMESTAMPTZ NOT NULL,
	order_total_cents BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS lab_order_items (
	id BIGSERIAL PRIMARY KEY,
	order_id BIGINT NOT NULL REFERENCES lab_orders(id) ON DELETE CASCADE,
	tenant_id BIGINT NOT NULL REFERENCES lab_tenants(id),
	sku TEXT NOT NULL,
	qty INTEGER NOT NULL,
	unit_price_cents INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_lab_customers_tenant_tier_id
	ON lab_customers (tenant_id, tier, id);

CREATE INDEX IF NOT EXISTS idx_lab_orders_tenant_customer_created
	ON lab_orders (tenant_id, customer_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_lab_order_items_tenant_order
	ON lab_order_items (tenant_id, order_id);`

type config struct {
	Mode               string
	ListenAddr         string
	DSN                string
	Duration           time.Duration
	Workers            int
	QPS                int
	QueryMode          string
	Statement          string
	ReportInterval     time.Duration
	MaxOpenConns       int
	MaxIdleConns       int
	ConnMaxLifetime    time.Duration
	ConnMaxIdleTime    time.Duration
	HealthQueryTimeout time.Duration
	TenantCount        int
	CustomersPerTenant int
	OrdersPerCustomer  int
	ItemsPerOrder      int
	CustomerWindow     int
	RecentWindow       time.Duration
	RecentOrderLimit   int
	ResultLimit        int
	MinTier            int
	SeedTruncate       bool
	StatsLikePattern   string
	StatsLimit         int
}

type counters struct {
	requests uint64
	errors   uint64
	latency  uint64
	rows     uint64
}

type queryArgs struct {
	TenantID    int64
	CustomerMin int64
	CustomerMax int64
	Since       time.Time
	RecentLimit int
	MinTier     int
	ResultLimit int
}

type statementStat struct {
	Query         string
	Calls         int64
	Rows          int64
	TotalExecTime float64
	MeanExecTime  float64
}

func main() {
	cfg := loadConfig()

	logger := log.New(os.Stdout, "", log.LstdFlags|log.Lmicroseconds)

	db, err := sql.Open("postgres", cfg.DSN)
	if err != nil {
		logger.Fatalf("open db: %v", err)
	}
	defer db.Close()

	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.ConnMaxLifetime)
	db.SetConnMaxIdleTime(cfg.ConnMaxIdleTime)

	switch cfg.Mode {
	case "init":
		if err := pingDB(db, cfg.HealthQueryTimeout); err != nil {
			logger.Fatalf("ping db: %v", err)
		}
		if err := initSchema(context.Background(), db); err != nil {
			logger.Fatalf("init schema: %v", err)
		}
		logger.Printf("schema initialized")
		return
	case "seed":
		if err := pingDB(db, cfg.HealthQueryTimeout); err != nil {
			logger.Fatalf("ping db: %v", err)
		}
		if err := initSchema(context.Background(), db); err != nil {
			logger.Fatalf("init schema: %v", err)
		}
		if err := seedData(context.Background(), db, cfg, logger); err != nil {
			logger.Fatalf("seed data: %v", err)
		}
		logger.Printf("seed completed")
		return
	case "report":
		if err := pingDB(db, cfg.HealthQueryTimeout); err != nil {
			logger.Fatalf("ping db: %v", err)
		}
		stats, err := fetchStatementStats(context.Background(), db, cfg)
		if err != nil {
			logger.Fatalf("fetch statement stats: %v", err)
		}
		for i, stat := range stats {
			logger.Printf(
				"statement_stats rank=%d calls=%d rows=%d total_exec_time_ms=%.3f mean_exec_time_ms=%.6f query=%q",
				i+1,
				stat.Calls,
				stat.Rows,
				stat.TotalExecTime,
				stat.MeanExecTime,
				stat.Query,
			)
		}
		if len(stats) == 0 {
			logger.Printf("statement_stats no_matches pattern=%q", cfg.StatsLikePattern)
		}
		return
	case "reset-stats":
		if err := pingDB(db, cfg.HealthQueryTimeout); err != nil {
			logger.Fatalf("ping db: %v", err)
		}
		if err := resetStatementStats(context.Background(), db); err != nil {
			logger.Fatalf("reset statement stats: %v", err)
		}
		logger.Printf("statement_stats reset")
		return
	case "load":
	default:
		logger.Fatalf("unsupported mode: %s", cfg.Mode)
	}

	if err := pingDB(db, cfg.HealthQueryTimeout); err != nil {
		logger.Fatalf("ping db: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	stats := &counters{}
	httpSrv := &http.Server{
		Addr:    cfg.ListenAddr,
		Handler: buildMux(db, cfg, stats),
	}

	go func() {
		logger.Printf("http server listening on %s", cfg.ListenAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Fatalf("http server: %v", err)
		}
	}()

	if cfg.Duration > 0 {
		runLoad(ctx, db, cfg, stats, logger)
		stop()
	}

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
}

func loadConfig() config {
	cfg := config{}
	flag.StringVar(&cfg.Mode, "mode", getEnv("APP_MODE", "load"), "load|init|seed")
	flag.StringVar(&cfg.ListenAddr, "listen-addr", getEnv("LISTEN_ADDR", ":8080"), "HTTP listen address")
	flag.StringVar(&cfg.DSN, "dsn", resolveDSN(), "PostgreSQL DSN")
	flag.DurationVar(&cfg.Duration, "duration", mustDuration(getEnv("DURATION", "0s")), "load duration; 0 disables background load")
	flag.IntVar(&cfg.Workers, "workers", mustInt(getEnv("WORKERS", "16")), "number of concurrent workers")
	flag.IntVar(&cfg.QPS, "qps", mustInt(getEnv("QPS", "0")), "global target QPS; 0 means unlimited")
	flag.StringVar(&cfg.QueryMode, "query-mode", getEnv("QUERY_MODE", "simple"), "simple|prepare")
	flag.StringVar(&cfg.Statement, "statement", getEnv("STATEMENT", defaultStatement), "statement to execute")
	flag.DurationVar(&cfg.ReportInterval, "report-interval", mustDuration(getEnv("REPORT_INTERVAL", "5s")), "periodic metrics log interval")
	flag.IntVar(&cfg.MaxOpenConns, "max-open-conns", mustInt(getEnv("MAX_OPEN_CONNS", "64")), "database/sql max open conns")
	flag.IntVar(&cfg.MaxIdleConns, "max-idle-conns", mustInt(getEnv("MAX_IDLE_CONNS", "64")), "database/sql max idle conns")
	flag.DurationVar(&cfg.ConnMaxLifetime, "conn-max-lifetime", mustDuration(getEnv("CONN_MAX_LIFETIME", "0s")), "connection max lifetime")
	flag.DurationVar(&cfg.ConnMaxIdleTime, "conn-max-idle-time", mustDuration(getEnv("CONN_MAX_IDLE_TIME", "0s")), "connection max idle time")
	flag.DurationVar(&cfg.HealthQueryTimeout, "health-query-timeout", mustDuration(getEnv("HEALTH_QUERY_TIMEOUT", "3s")), "ping timeout")
	flag.IntVar(&cfg.TenantCount, "tenant-count", mustInt(getEnv("TENANT_COUNT", "8")), "number of tenants for seed and load")
	flag.IntVar(&cfg.CustomersPerTenant, "customers-per-tenant", mustInt(getEnv("CUSTOMERS_PER_TENANT", "2000")), "customers per tenant")
	flag.IntVar(&cfg.OrdersPerCustomer, "orders-per-customer", mustInt(getEnv("ORDERS_PER_CUSTOMER", "40")), "orders per customer for seed")
	flag.IntVar(&cfg.ItemsPerOrder, "items-per-order", mustInt(getEnv("ITEMS_PER_ORDER", "4")), "items per order for seed")
	flag.IntVar(&cfg.CustomerWindow, "customer-window", mustInt(getEnv("CUSTOMER_WINDOW", "250")), "customer id range width for each query")
	flag.DurationVar(&cfg.RecentWindow, "recent-window", mustDuration(getEnv("RECENT_WINDOW", "720h")), "time window scanned by each query")
	flag.IntVar(&cfg.RecentOrderLimit, "recent-order-limit", mustInt(getEnv("RECENT_ORDER_LIMIT", "400")), "CTE order limit")
	flag.IntVar(&cfg.ResultLimit, "result-limit", mustInt(getEnv("RESULT_LIMIT", "50")), "final result row limit")
	flag.IntVar(&cfg.MinTier, "min-tier", mustInt(getEnv("MIN_TIER", "2")), "minimum customer tier filter")
	flag.BoolVar(&cfg.SeedTruncate, "seed-truncate", mustBool(getEnv("SEED_TRUNCATE", "false")), "truncate tables before seeding")
	flag.StringVar(&cfg.StatsLikePattern, "stats-like-pattern", getEnv("STATS_LIKE_PATTERN", "%"), "ILIKE filter for report mode")
	flag.IntVar(&cfg.StatsLimit, "stats-limit", mustInt(getEnv("STATS_LIMIT", "20")), "row limit for report mode")
	flag.Parse()

	if cfg.DSN == "" {
		log.Fatal("DATABASE_URL or -dsn is required")
	}

	switch cfg.QueryMode {
	case "simple", "prepare":
	default:
		log.Fatalf("unsupported query mode: %s", cfg.QueryMode)
	}

	if cfg.Workers <= 0 || cfg.ReportInterval <= 0 || cfg.TenantCount <= 0 || cfg.CustomersPerTenant <= 0 {
		log.Fatal("invalid non-positive configuration")
	}
	if cfg.CustomerWindow <= 0 || cfg.RecentOrderLimit <= 0 || cfg.ResultLimit <= 0 {
		log.Fatal("window and limit settings must be > 0")
	}

	return cfg
}

func fetchStatementStats(ctx context.Context, db *sql.DB, cfg config) ([]statementStat, error) {
	rows, err := db.QueryContext(ctx, `
SELECT
	query,
	calls,
	rows,
	total_exec_time,
	mean_exec_time
FROM pg_stat_statements
WHERE query ILIKE $1
ORDER BY total_exec_time DESC
LIMIT $2
`, cfg.StatsLikePattern, cfg.StatsLimit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var stats []statementStat
	for rows.Next() {
		var s statementStat
		if err := rows.Scan(&s.Query, &s.Calls, &s.Rows, &s.TotalExecTime, &s.MeanExecTime); err != nil {
			return nil, err
		}
		stats = append(stats, s)
	}
	return stats, rows.Err()
}

func resetStatementStats(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, `SELECT pg_stat_statements_reset()`)
	return err
}

func buildMux(db *sql.DB, cfg config, stats *counters) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := pingDB(db, cfg.HealthQueryTimeout); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		dbs := db.Stats()
		req := atomic.LoadUint64(&stats.requests)
		errs := atomic.LoadUint64(&stats.errors)
		rows := atomic.LoadUint64(&stats.rows)
		totalLatency := atomic.LoadUint64(&stats.latency)
		avgLatencyMs := 0.0
		avgRows := 0.0
		if req > 0 {
			avgLatencyMs = float64(totalLatency) / float64(req) / float64(time.Millisecond)
			avgRows = float64(rows) / float64(req)
		}

		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintf(w, "requests_total %d\n", req)
		fmt.Fprintf(w, "errors_total %d\n", errs)
		fmt.Fprintf(w, "rows_total %d\n", rows)
		fmt.Fprintf(w, "rows_avg %.3f\n", avgRows)
		fmt.Fprintf(w, "latency_avg_ms %.3f\n", avgLatencyMs)
		fmt.Fprintf(w, "db_open_connections %d\n", dbs.OpenConnections)
		fmt.Fprintf(w, "db_in_use %d\n", dbs.InUse)
		fmt.Fprintf(w, "db_idle %d\n", dbs.Idle)
		fmt.Fprintf(w, "db_wait_count %d\n", dbs.WaitCount)
		fmt.Fprintf(w, "db_wait_duration_ms %.3f\n", float64(dbs.WaitDuration)/float64(time.Millisecond))
	})
	return mux
}

func runLoad(ctx context.Context, db *sql.DB, cfg config, stats *counters, logger *log.Logger) {
	logger.Printf(
		"starting load: duration=%s workers=%d qps=%d query_mode=%s tenant_count=%d customers_per_tenant=%d recent_order_limit=%d result_limit=%d",
		cfg.Duration,
		cfg.Workers,
		cfg.QPS,
		cfg.QueryMode,
		cfg.TenantCount,
		cfg.CustomersPerTenant,
		cfg.RecentOrderLimit,
		cfg.ResultLimit,
	)

	runCtx, cancel := context.WithTimeout(ctx, cfg.Duration)
	defer cancel()

	var wg sync.WaitGroup
	perWorkerInterval := time.Duration(0)
	if cfg.QPS > 0 {
		perWorkerRate := float64(cfg.QPS) / float64(cfg.Workers)
		if perWorkerRate > 0 {
			perWorkerInterval = time.Duration(math.Round(float64(time.Second) / perWorkerRate))
		}
	}

	for i := 0; i < cfg.Workers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			runWorker(runCtx, db, cfg, stats, logger, workerID, perWorkerInterval)
		}(i)
	}

	ticker := time.NewTicker(cfg.ReportInterval)
	defer ticker.Stop()

	start := time.Now()
	lastRequests := uint64(0)
	lastErrors := uint64(0)

	for {
		select {
		case <-runCtx.Done():
			wg.Wait()
			req := atomic.LoadUint64(&stats.requests)
			errs := atomic.LoadUint64(&stats.errors)
			rows := atomic.LoadUint64(&stats.rows)
			totalLatency := atomic.LoadUint64(&stats.latency)
			avgLatencyMs := 0.0
			if req > 0 {
				avgLatencyMs = float64(totalLatency) / float64(req) / float64(time.Millisecond)
			}
			logger.Printf(
				"load finished: elapsed=%s requests=%d errors=%d rows=%d avg_latency_ms=%.3f",
				time.Since(start).Round(time.Millisecond),
				req,
				errs,
				rows,
				avgLatencyMs,
			)
			return
		case <-ticker.C:
			req := atomic.LoadUint64(&stats.requests)
			errs := atomic.LoadUint64(&stats.errors)
			rows := atomic.LoadUint64(&stats.rows)
			periodReq := req - lastRequests
			periodErrs := errs - lastErrors
			lastRequests = req
			lastErrors = errs
			logger.Printf(
				"progress: elapsed=%s total_requests=%d total_errors=%d total_rows=%d interval_qps=%d interval_errors=%d open_conns=%d in_use=%d idle=%d",
				time.Since(start).Round(time.Millisecond),
				req,
				errs,
				rows,
				periodReq/uint64(cfg.ReportInterval.Seconds()),
				periodErrs,
				db.Stats().OpenConnections,
				db.Stats().InUse,
				db.Stats().Idle,
			)
		}
	}
}

func runWorker(ctx context.Context, db *sql.DB, cfg config, stats *counters, logger *log.Logger, workerID int, interval time.Duration) {
	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerID)*7919))
	var ticker *time.Ticker
	if interval > 0 {
		ticker = time.NewTicker(interval)
		defer ticker.Stop()
	}

	switch cfg.QueryMode {
	case "simple":
		runSimpleWorker(ctx, db, cfg, stats, rng, ticker)
	case "prepare":
		// Optional control path for explicitly prepared statements.
		conn, err := db.Conn(ctx)
		if err != nil {
			logger.Printf("worker=%d acquire conn: %v", workerID, err)
			atomic.AddUint64(&stats.errors, 1)
			return
		}
		defer conn.Close()

		stmt, err := conn.PrepareContext(ctx, cfg.Statement)
		if err != nil {
			logger.Printf("worker=%d prepare: %v", workerID, err)
			atomic.AddUint64(&stats.errors, 1)
			return
		}
		defer stmt.Close()

		runPreparedWorker(ctx, stmt, cfg, stats, rng, ticker)
	}
}

func runSimpleWorker(ctx context.Context, db *sql.DB, cfg config, stats *counters, rng *rand.Rand, ticker *time.Ticker) {
	for {
		if !waitTurn(ctx, ticker) {
			return
		}
		args := nextQueryArgs(cfg, rng)
		execOnce(ctx, stats, func(runCtx context.Context) (int, error) {
			rows, err := db.QueryContext(runCtx, cfg.Statement, args.toSlice()...)
			if err != nil {
				return 0, err
			}
			defer rows.Close()
			return scanRows(rows)
		})
	}
}

func runPreparedWorker(ctx context.Context, stmt *sql.Stmt, cfg config, stats *counters, rng *rand.Rand, ticker *time.Ticker) {
	for {
		if !waitTurn(ctx, ticker) {
			return
		}
		args := nextQueryArgs(cfg, rng)
		execOnce(ctx, stats, func(runCtx context.Context) (int, error) {
			rows, err := stmt.QueryContext(runCtx, args.toSlice()...)
			if err != nil {
				return 0, err
			}
			defer rows.Close()
			return scanRows(rows)
		})
	}
}

func execOnce(ctx context.Context, stats *counters, fn func(context.Context) (int, error)) {
	runCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	start := time.Now()
	rowCount, err := fn(runCtx)
	atomic.AddUint64(&stats.requests, 1)
	atomic.AddUint64(&stats.latency, uint64(time.Since(start)))
	atomic.AddUint64(&stats.rows, uint64(rowCount))
	if err != nil {
		atomic.AddUint64(&stats.errors, 1)
	}
}

func scanRows(rows *sql.Rows) (int, error) {
	count := 0
	for rows.Next() {
		var customerID int64
		var orderCount int64
		var totalCents int64
		var itemTotalCents int64
		var lastOrderAt time.Time
		if err := rows.Scan(&customerID, &orderCount, &totalCents, &itemTotalCents, &lastOrderAt); err != nil {
			return count, err
		}
		count++
	}
	return count, rows.Err()
}

func nextQueryArgs(cfg config, rng *rand.Rand) queryArgs {
	tenantID := int64(rng.Intn(cfg.TenantCount) + 1)
	window := cfg.CustomerWindow
	if window > cfg.CustomersPerTenant {
		window = cfg.CustomersPerTenant
	}

	start := 1
	if cfg.CustomersPerTenant > window {
		start = rng.Intn(cfg.CustomersPerTenant-window+1) + 1
	}

	return queryArgs{
		TenantID:    tenantID,
		CustomerMin: int64(start),
		CustomerMax: int64(start + window - 1),
		Since:       time.Now().Add(-cfg.RecentWindow),
		RecentLimit: cfg.RecentOrderLimit,
		MinTier:     cfg.MinTier,
		ResultLimit: cfg.ResultLimit,
	}
}

func (q queryArgs) toSlice() []any {
	return []any{
		q.TenantID,
		q.CustomerMin,
		q.CustomerMax,
		q.Since,
		q.RecentLimit,
		q.MinTier,
		q.ResultLimit,
	}
}

func initSchema(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, schemaSQL)
	return err
}

func seedData(ctx context.Context, db *sql.DB, cfg config, logger *log.Logger) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if cfg.SeedTruncate {
		if _, err := tx.ExecContext(ctx, `
TRUNCATE TABLE lab_order_items, lab_orders, lab_customers, lab_tenants RESTART IDENTITY CASCADE
`); err != nil {
			return err
		}
	}

	logger.Printf(
		"seeding: tenants=%d customers_per_tenant=%d orders_per_customer=%d items_per_order=%d truncate=%t",
		cfg.TenantCount,
		cfg.CustomersPerTenant,
		cfg.OrdersPerCustomer,
		cfg.ItemsPerOrder,
		cfg.SeedTruncate,
	)

	if _, err := tx.ExecContext(ctx, `
INSERT INTO lab_tenants (id, name)
SELECT tenant_id, format('tenant-%s', tenant_id)
FROM generate_series(1, $1) AS tenant_id
ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name
`, cfg.TenantCount); err != nil {
		return err
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO lab_customers (tenant_id, external_ref, tier, created_at)
SELECT
	t.tenant_id,
	format('cust-%s-%s', t.tenant_id, c.customer_no),
	1 + ((t.tenant_id + c.customer_no) % 3),
	now() - make_interval(days => (c.customer_no % 365))
FROM generate_series(1, $1) AS t(tenant_id)
CROSS JOIN generate_series(1, $2) AS c(customer_no)
ON CONFLICT (tenant_id, external_ref) DO NOTHING
`, cfg.TenantCount, cfg.CustomersPerTenant); err != nil {
		return err
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO lab_orders (tenant_id, customer_id, status, created_at, order_total_cents)
SELECT
	c.tenant_id,
	c.id,
	1 + ((c.id + o.order_no) % 4),
	now()
	  - make_interval(days => (o.order_no % 90))
	  - make_interval(secs => ((c.id + o.order_no) % 86400)),
	1000 + ((c.id * 13 + o.order_no * 37) % 90000)
FROM lab_customers c
CROSS JOIN generate_series(1, $1) AS o(order_no)
LEFT JOIN lab_orders existing
  ON existing.tenant_id = c.tenant_id
 AND existing.customer_id = c.id
 AND existing.status = 1 + ((c.id + o.order_no) % 4)
 AND existing.created_at = now()
	  - make_interval(days => (o.order_no % 90))
	  - make_interval(secs => ((c.id + o.order_no) % 86400))
WHERE existing.id IS NULL
`, cfg.OrdersPerCustomer); err != nil {
		return err
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO lab_order_items (order_id, tenant_id, sku, qty, unit_price_cents)
SELECT
	o.id,
	o.tenant_id,
	format('sku-%s', ((o.id + i.item_no) % 5000)),
	1 + ((o.id + i.item_no) % 5),
	100 + ((o.id * 17 + i.item_no * 29) % 5000)
FROM lab_orders o
CROSS JOIN generate_series(1, $1) AS i(item_no)
LEFT JOIN lab_order_items existing
  ON existing.order_id = o.id
 AND existing.sku = format('sku-%s', ((o.id + i.item_no) % 5000))
WHERE existing.id IS NULL
`, cfg.ItemsPerOrder); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	return analyzeTables(ctx, db)
}

func analyzeTables(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, `
ANALYZE lab_tenants;
ANALYZE lab_customers;
ANALYZE lab_orders;
ANALYZE lab_order_items;
`)
	return err
}

func waitTurn(ctx context.Context, ticker *time.Ticker) bool {
	if ticker == nil {
		select {
		case <-ctx.Done():
			return false
		default:
			return true
		}
	}

	select {
	case <-ctx.Done():
		return false
	case <-ticker.C:
		return true
	}
}

func pingDB(db *sql.DB, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return db.PingContext(ctx)
}

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok && value != "" {
		return value
	}
	return fallback
}

func resolveDSN() string {
	if dsn := os.Getenv("DATABASE_URL"); dsn != "" {
		return dsn
	}

	host := os.Getenv("DB_HOST")
	user := os.Getenv("DB_USERNAME")
	password := os.Getenv("DB_PASSWORD")
	dbName := getEnv("DB_NAME", "postgres")
	port := getEnv("DB_PORT", "5432")
	sslMode := getEnv("DB_SSLMODE", "require")
	appName := os.Getenv("DB_APP_NAME")

	if host == "" || user == "" || password == "" {
		return ""
	}

	query := url.Values{}
	query.Set("sslmode", sslMode)
	if appName != "" {
		query.Set("application_name", appName)
	}

	return (&url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(user, password),
		Host:     fmt.Sprintf("%s:%s", host, port),
		Path:     dbName,
		RawQuery: query.Encode(),
	}).String()
}

func mustInt(value string) int {
	v, err := strconv.Atoi(value)
	if err != nil {
		log.Fatalf("invalid int %q: %v", value, err)
	}
	return v
}

func mustBool(value string) bool {
	v, err := strconv.ParseBool(value)
	if err != nil {
		log.Fatalf("invalid bool %q: %v", value, err)
	}
	return v
}

func mustDuration(value string) time.Duration {
	v, err := time.ParseDuration(value)
	if err != nil {
		log.Fatalf("invalid duration %q: %v", value, err)
	}
	return v
}
