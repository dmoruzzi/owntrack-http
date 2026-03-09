package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

type Logger struct{}

func (l Logger) Print(level, msg string, fields map[string]interface{}) {
	entry := map[string]interface{}{
		"timestamp": time.Now().UTC().Format(time.RFC3339),
		"level":     level,
		"message":   msg,
	}
	for k, v := range fields {
		entry[k] = v
	}
	if data, err := json.Marshal(entry); err == nil {
		log.Println(string(data))
	}
}

var logger Logger

const maxBodySize = 10 << 20

var db *sql.DB

type Location struct {
	Type             string   `json:"_type"`
	ID               string   `json:"_id"`
	Lat              float64  `json:"lat"`
	Lon              float64  `json:"lon"`
	Accuracy         int      `json:"acc"`
	Altitude         int      `json:"alt"`
	Battery          int      `json:"batt"`
	BatteryStatus    int      `json:"bs"`
	Speed            int      `json:"vel"`
	Course           int      `json:"cog"`
	Topic            string   `json:"topic"`
	Timestamp        int      `json:"tst"`
	CreatedAt        int      `json:"created_at"`
	Trigger          string   `json:"t"`
	TID              string   `json:"tid"`
	VertAcc          int      `json:"vac"`
	Pressure         float64  `json:"p"`
	POI              string   `json:"poi"`
	Connection       string   `json:"conn"`
	Tag              string   `json:"tag"`
	InRegions        []string `json:"inregions"`
	InRIDs           []string `json:"inrids"`
	SSID             string   `json:"SSID"`
	BSSID            string   `json:"BSSID"`
	Monitoring       int      `json:"m"`
	MotionActivities []string `json:"motionactivities"`
}

type Status struct {
	Type    string                 `json:"_type"`
	ID      string                 `json:"_id"`
	Topic   string                 `json:"topic"`
	IOS     map[string]interface{} `json:"iOS"`
	Android map[string]interface{} `json:"android"`
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func initDB() error {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		host := getEnv("POSTGRES_HOST", "localhost")
		port := getEnv("POSTGRES_PORT", "5432")
		user := getEnv("POSTGRES_USER", "owntracks")
		password := getEnv("POSTGRES_PASSWORD", "owntracks")
		dbname := getEnv("POSTGRES_DB", "owntracks")
		databaseURL = fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable", user, password, host, port, dbname)
	}

	var err error
	db, err = sql.Open("pgx", databaseURL)
	if err != nil {
		return err
	}

	if err = db.Ping(); err != nil {
		return err
	}

	queries := []string{
		`CREATE TABLE IF NOT EXISTS locations (
			id SERIAL PRIMARY KEY,
			device_id TEXT,
			latitude DOUBLE PRECISION NOT NULL,
			longitude DOUBLE PRECISION NOT NULL,
			accuracy INTEGER,
			altitude INTEGER,
			battery INTEGER,
			battery_status INTEGER,
			speed INTEGER,
			course INTEGER,
			vert_accuracy INTEGER,
			pressure DOUBLE PRECISION,
			poi TEXT,
			connection TEXT,
			tag TEXT,
			in_regions TEXT[],
			in_rids TEXT[],
			ssid TEXT,
			bssid TEXT,
			monitoring INTEGER,
			motion_activities TEXT[],
			trigger TEXT,
			tid TEXT,
			topic TEXT,
			tst TIMESTAMP,
			created_at TIMESTAMP DEFAULT NOW()
		)`,
		`CREATE TABLE IF NOT EXISTS statuses (
			id SERIAL PRIMARY KEY,
			device_id TEXT,
			ot_id TEXT,
			type TEXT,
			topic TEXT,
			ios JSONB,
			android JSONB,
			created_at TIMESTAMP DEFAULT NOW()
		)`,
	}

	for _, q := range queries {
		if _, err := db.Exec(q); err != nil {
			return err
		}
	}

	indexes := []string{
		`CREATE INDEX IF NOT EXISTS idx_locations_topic ON locations(topic)`,
		`CREATE INDEX IF NOT EXISTS idx_locations_tst ON locations(tst)`,
		`CREATE INDEX IF NOT EXISTS idx_statuses_topic ON statuses(topic)`,
		`CREATE INDEX IF NOT EXISTS idx_statuses_ot_id ON statuses(ot_id)`,
	}

	for _, idx := range indexes {
		if _, err := db.Exec(idx); err != nil {
			return err
		}
	}

	return nil
}

func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		r.Body = http.MaxBytesReader(w, r.Body, maxBodySize)

		var bodyBytes []byte
		if r.Body != nil {
			bodyBytes, _ = io.ReadAll(r.Body)
		}

		r.Body = io.NopCloser(bytes.NewBuffer(bodyBytes))

		logger.Print("info", "incoming request", map[string]interface{}{
			"remote_addr":    r.RemoteAddr,
			"method":         r.Method,
			"url":            r.URL.String(),
			"content_length": r.ContentLength,
			"headers":        r.Header,
			"body":           string(bodyBytes),
		})

		next.ServeHTTP(w, r)

		logger.Print("info", "request completed", map[string]interface{}{
			"duration_ms": time.Since(start).Milliseconds(),
		})
	})
}

func uploadHandler(w http.ResponseWriter, r *http.Request) {
	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		logger.Print("error", "failed to read body", map[string]interface{}{"error": err.Error()})
		http.Error(w, "Failed to read body", http.StatusBadRequest)
		return
	}

	r.Body = io.NopCloser(bytes.NewBuffer(bodyBytes))

	var data map[string]interface{}
	if err := json.Unmarshal(bodyBytes, &data); err != nil {
		logger.Print("error", "failed to parse JSON", map[string]interface{}{"error": err.Error()})
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	msgType, ok := data["_type"].(string)
	if !ok {
		logger.Print("warn", "unknown message type", map[string]interface{}{"body": string(bodyBytes)})
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("Upload received\n"))
		return
	}

	topic, _ := data["topic"].(string)
	deviceID := extractDeviceID(topic)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	switch msgType {
	case "location":
		var loc Location
		if err := json.Unmarshal(bodyBytes, &loc); err != nil {
			logger.Print("error", "failed to parse location", map[string]interface{}{"error": err.Error()})
		} else {
			tst := time.Unix(int64(loc.Timestamp), 0)
			var regions, rids []string
			if loc.InRegions != nil {
				regions = loc.InRegions
			}
			if loc.InRIDs != nil {
				rids = loc.InRIDs
			}
			var motion []string
			if loc.MotionActivities != nil {
				motion = loc.MotionActivities
			}
			_, err := db.ExecContext(ctx,
				`INSERT INTO locations (device_id, latitude, longitude, accuracy, altitude, battery, battery_status, speed, course, vert_accuracy, pressure, poi, connection, tag, in_regions, in_rids, ssid, bssid, monitoring, motion_activities, trigger, tid, topic, tst) 
				 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24)`,
				loc.ID, loc.Lat, loc.Lon, loc.Accuracy, loc.Altitude, loc.Battery, loc.BatteryStatus, loc.Speed, loc.Course, loc.VertAcc, loc.Pressure, loc.POI, loc.Connection, loc.Tag, regions, rids, loc.SSID, loc.BSSID, loc.Monitoring, motion, loc.Trigger, loc.TID, loc.Topic, tst)
			if err != nil {
				logger.Print("error", "failed to insert location", map[string]interface{}{"error": err.Error()})
			} else {
				logger.Print("info", "location saved", map[string]interface{}{"device_id": loc.ID, "topic": topic})
			}
		}

	case "status":
		if os.Getenv("log_statuses") != "True" {
			break
		}
		var status Status
		if err := json.Unmarshal(bodyBytes, &status); err != nil {
			logger.Print("error", "failed to parse status", map[string]interface{}{"error": err.Error()})
		} else {
			var iosJSON, androidJSON []byte
			if status.IOS != nil {
				iosJSON, _ = json.Marshal(status.IOS)
			}
			if status.Android != nil {
				androidJSON, _ = json.Marshal(status.Android)
			}
			_, err := db.ExecContext(ctx,
				`INSERT INTO statuses (device_id, ot_id, type, topic, ios, android) VALUES ($1, $2, $3, $4, $5, $6)`,
				deviceID, status.ID, status.Type, status.Topic, iosJSON, androidJSON)
			if err != nil {
				logger.Print("error", "failed to insert status", map[string]interface{}{"error": err.Error()})
			} else {
				logger.Print("info", "status saved", map[string]interface{}{"device_id": deviceID, "topic": topic})
			}
		}

	case "encrypted":
		logger.Print("info", "encrypted message received", map[string]interface{}{"topic": topic, "action": "skipped"})

	case "request":
		logger.Print("info", "request message received", map[string]interface{}{"topic": topic, "action": "skipped"})

	default:
		logger.Print("warn", "unknown message type", map[string]interface{}{"type": msgType, "topic": topic})
	}

	w.WriteHeader(http.StatusOK)
	w.Write([]byte("Upload received\n"))
}

func extractDeviceID(topic string) string {
	if topic == "" {
		return ""
	}
	var deviceID string
	n, _ := fmt.Sscanf(topic, "owntracks/%*[^/]/%s", &deviceID)
	if n > 0 {
		return deviceID
	}
	return ""
}

func main() {
	logger.Print("info", "initializing database", nil)
	if err := initDB(); err != nil {
		logger.Print("error", "failed to initialize database", map[string]interface{}{"error": err.Error()})
		os.Exit(1)
	}
	logger.Print("info", "database initialized", nil)

	port := getPort()
	addr := ":" + port

	logger.Print("info", "server starting", map[string]interface{}{"addr": addr})

	mux := http.NewServeMux()
	mux.HandleFunc("/upload", uploadHandler)
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	loggedMux := loggingMiddleware(mux)

	srv := &http.Server{
		Addr:         addr,
		Handler:      loggedMux,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Print("error", "failed to start server", map[string]interface{}{"error": err.Error()})
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Print("info", "shutting down server", nil)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		logger.Print("error", "server forced to shutdown", map[string]interface{}{"error": err.Error()})
	}

	logger.Print("info", "server exited", nil)
}

func getPort() string {
	if port := os.Getenv("PORT"); port != "" {
		return port
	}
	return "8000"
}
