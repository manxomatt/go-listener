package main

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"
)

type Config struct {
	ListenAddr             string
	WorkerConcurrency      int
	QueueSize              int
	Timezone               string
	Location               *time.Location
	DBHost                 string
	DBPort                 string
	DBName                 string
	DBUser                 string
	DBPass                 string
	DBMaxOpenConns         int
	DBMaxIdleConns         int
	NewTableStructure      bool
	LocationFilter         bool
	Enable1024WeekRollover bool
	PathRoot               string
	URLRoot                string
	URLShop                string
	URLAPI                 string
	ServerName             string
	GeocoderService        string
	GeocoderCache          bool
	ForwardEventsURL       string
	ForwardEventsTimeoutMs int
	UseNativeEvents        bool
	TraceIMEIs             string
	TraceLogFile           string
	LogFile                string

	// s_service.php & s_events.php settings
	HWKey                                string
	EnableServiceScheduler               bool
	ConnectionTimeout                    int
	HistoryPeriod                        int
	HistoryDeleteBatchSize               int
	ReportsSchedule                      bool
	NotifyAccountExpire                  bool
	NotifyAccountExpirePeriod            int
	NotifyObjExpire                      bool
	NotifyObjExpirePeriod                int
	UsageEmailDaily                      int
	UsageSMSDaily                        int
	UsageAPIDaily                        int
	EmailFrom                            string
	EmailNoReply                         string
	EmailSignature                       string
	EmailSMTP                            bool
	EmailSMTPHost                        string
	EmailSMTPPort                        int
	EmailSMTPAuth                        bool
	EmailSMTPSecure                      string
	EmailSMTPUsername                    string
	EmailSMTPPassword                    string
	SMSGateway                           bool
	SMSGatewayType                       string
	SMSGatewayNumberFilter               string
	SMSGatewayURL                        string
	SMSGatewayIdentifier                 string
	DBBackupTime                         string
	DBBackupEmail                        string
	ServerCleanupUsersAE                 bool
	ServerCleanupUsersDays               int
	ServerCleanupObjectsNotActivatedAE   bool
	ServerCleanupObjectsNotActivatedDays int
	ServerCleanupObjectsNotUsedAE        bool
	ServerCleanupDbJunkAE                bool
}

func LoadEnvFile(filename string) {
	file, err := os.Open(filename)
	if err != nil {
		return
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.SplitN(line, "=", 2)
		if len(parts) != 2 {
			continue
		}
		key := strings.TrimSpace(parts[0])
		val := strings.TrimSpace(parts[1])
		val = strings.Trim(val, `"'`)
		if _, exists := os.LookupEnv(key); !exists {
			_ = os.Setenv(key, val)
		}
	}
}

func LoadConfig() Config {
	if _, err := os.Stat(".env"); err == nil {
		LoadEnvFile(".env")
	} else if exePath, err := os.Executable(); err == nil {
		LoadEnvFile(filepath.Join(filepath.Dir(exePath), ".env"))
	}

	tzName := strings.TrimSpace(getEnv("TIMEZONE", "UTC"))
	loc, err := ParseTimezone(tzName)
	if err != nil {
		log.Printf("[WARN] Invalid TIMEZONE=%q (%v), falling back to UTC", tzName, err)
		tzName = "UTC"
		loc = time.UTC
	}

	return Config{
		ListenAddr:             getEnv("LISTEN_ADDR", ":8090"),
		WorkerConcurrency:      getEnvInt("WORKER_CONCURRENCY", 16),
		QueueSize:              getEnvInt("QUEUE_SIZE", 5000),
		Timezone:               tzName,
		Location:               loc,
		DBHost:                 getEnv("DB_HOST", "127.0.0.1"),
		DBPort:                 getEnv("DB_PORT", "3306"),
		DBName:                 getEnv("DB_NAME", "gs_gpstrace"),
		DBUser:                 getEnv("DB_USER", "admin_gsis2"),
		DBPass:                 getEnv("DB_PASS", "2Uh$px257"),
		DBMaxOpenConns:         getEnvInt("DB_MAX_OPEN_CONNS", 50),
		DBMaxIdleConns:         getEnvInt("DB_MAX_IDLE_CONNS", 20),
		NewTableStructure:      getEnvBool("NEW_TABLE_STRUCTURE", true),
		LocationFilter:         getEnvBool("LOCATION_FILTER", true),
		Enable1024WeekRollover: getEnvBool("ENABLE_1024_WEEK_ROLLOVER", true),
		PathRoot:               strings.TrimRight(getEnv("PATH_ROOT", "/var/www/s2-httpdocs"), "/"),
		URLRoot:                strings.TrimRight(getEnv("URL_ROOT", "https://s2.gsi-tracking.com"), "/"),
		URLShop:                getEnv("URL_SHOP", ""),
		URLAPI:                 getEnv("URL_API", ""),
		ServerName:             getEnv("SERVER_NAME", "S2.GSI-TRACKING.COM"),
		GeocoderService:        getEnv("GEOCODER_SERVICE", "pickpoint"),
		GeocoderCache:          getEnvBool("GEOCODER_CACHE", true),
		ForwardEventsURL:       getEnv("FORWARD_EVENTS_URL", ""),
		ForwardEventsTimeoutMs: getEnvInt("FORWARD_EVENTS_TIMEOUT_MS", 5000),
		UseNativeEvents:        getEnvBool("USE_NATIVE_EVENTS", false),
		TraceIMEIs:             getEnv("TRACE_IMEIS", ""),
		TraceLogFile:           getEnv("TRACE_LOG_FILE", ""),
		LogFile:                getEnv("LOG_FILE", ""),

		HWKey:                                getEnv("HW_KEY", ""),
		EnableServiceScheduler:               getEnvBool("ENABLE_SERVICE_SCHEDULER", false),
		ConnectionTimeout:                    getEnvInt("CONNECTION_TIMEOUT", 5),
		HistoryPeriod:                        getEnvInt("HISTORY_PERIOD", 60),
		HistoryDeleteBatchSize:               getEnvInt("HISTORY_DELETE_BATCH_SIZE", 10000),
		ReportsSchedule:                      getEnvBool("REPORTS_SCHEDULE", true),
		NotifyAccountExpire:                  getEnvBool("NOTIFY_ACCOUNT_EXPIRE", true),
		NotifyAccountExpirePeriod:            getEnvInt("NOTIFY_ACCOUNT_EXPIRE_PERIOD", 7),
		NotifyObjExpire:                      getEnvBool("NOTIFY_OBJ_EXPIRE", true),
		NotifyObjExpirePeriod:                getEnvInt("NOTIFY_OBJ_EXPIRE_PERIOD", 7),
		UsageEmailDaily:                      getEnvInt("USAGE_EMAIL_DAILY", 10000),
		UsageSMSDaily:                        getEnvInt("USAGE_SMS_DAILY", 10000),
		UsageAPIDaily:                        getEnvInt("USAGE_API_DAILY", 10000),
		EmailFrom:                            getEnv("EMAIL", ""),
		EmailNoReply:                         getEnv("EMAIL_NO_REPLY", ""),
		EmailSignature:                       strings.ReplaceAll(getEnv("EMAIL_SIGNATURE", ""), `\n`, "\n"),
		EmailSMTP:                            getEnvBool("EMAIL_SMTP", false),
		EmailSMTPHost:                        getEnv("EMAIL_SMTP_HOST", ""),
		EmailSMTPPort:                        getEnvInt("EMAIL_SMTP_PORT", 25),
		EmailSMTPAuth:                        getEnvBool("EMAIL_SMTP_AUTH", false),
		EmailSMTPSecure:                      strings.ToLower(strings.TrimSpace(getEnv("EMAIL_SMTP_SECURE", ""))),
		EmailSMTPUsername:                    getEnv("EMAIL_SMTP_USERNAME", ""),
		EmailSMTPPassword:                    getEnv("EMAIL_SMTP_PASSWORD", ""),
		SMSGateway:                           getEnvBool("SMS_GATEWAY", false),
		SMSGatewayType:                       strings.ToLower(strings.TrimSpace(getEnv("SMS_GATEWAY_TYPE", "http"))),
		SMSGatewayNumberFilter:               getEnv("SMS_GATEWAY_NUMBER_FILTER", ""),
		SMSGatewayURL:                        getEnv("SMS_GATEWAY_URL", ""),
		SMSGatewayIdentifier:                 getEnv("SMS_GATEWAY_IDENTIFIER", ""),
		DBBackupTime:                         getEnv("DB_BACKUP_TIME", "00:00"),
		DBBackupEmail:                        getEnv("DB_BACKUP_EMAIL", ""),
		ServerCleanupUsersAE:                 getEnvBool("SERVER_CLEANUP_USERS_AE", false),
		ServerCleanupUsersDays:               getEnvInt("SERVER_CLEANUP_USERS_DAYS", 30),
		ServerCleanupObjectsNotActivatedAE:   getEnvBool("SERVER_CLEANUP_OBJECTS_NOT_ACTIVATED_AE", false),
		ServerCleanupObjectsNotActivatedDays: getEnvInt("SERVER_CLEANUP_OBJECTS_NOT_ACTIVATED_DAYS", 30),
		ServerCleanupObjectsNotUsedAE:        getEnvBool("SERVER_CLEANUP_OBJECTS_NOT_USED_AE", false),
		ServerCleanupDbJunkAE:                getEnvBool("SERVER_CLEANUP_DB_JUNK_AE", false),
	}
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		if parsed, err := strconv.Atoi(v); err == nil {
			return parsed
		}
	}
	return fallback
}

func getEnvBool(key string, fallback bool) bool {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		vLower := strings.ToLower(strings.TrimSpace(v))
		return vLower == "true" || vLower == "1" || vLower == "yes"
	}
	return fallback
}

var tzOffsetRegex = regexp.MustCompile(`(?i)^(?:(?:utc|gmt)\s*)?([+-])\s*(\d{1,2})(?::?(\d{2}))?$`)

// ParseTimezone parses an IANA timezone name (e.g. "Asia/Jakarta") or a fixed offset
// (e.g. "UTC+7", "UTC+07:00", "+07:00", "+7", "GMT-5") into a *time.Location.
func ParseTimezone(tz string) (*time.Location, error) {
	tz = strings.TrimSpace(tz)
	if tz == "" || strings.EqualFold(tz, "UTC") || strings.EqualFold(tz, "GMT") || strings.EqualFold(tz, "Z") {
		return time.UTC, nil
	}

	if loc, err := time.LoadLocation(tz); err == nil {
		return loc, nil
	}

	if m := tzOffsetRegex.FindStringSubmatch(tz); len(m) > 0 {
		sign := 1
		if m[1] == "-" {
			sign = -1
		}
		hours, _ := strconv.Atoi(m[2])
		mins := 0
		if m[3] != "" {
			mins, _ = strconv.Atoi(m[3])
		}
		if hours > 14 || mins > 59 || (hours == 14 && mins > 0) {
			return nil, fmt.Errorf("offset out of range: %s", tz)
		}
		offsetSec := sign * (hours*3600 + mins*60)
		var label string
		if mins == 0 {
			label = fmt.Sprintf("UTC%s%d", m[1], hours)
		} else {
			label = fmt.Sprintf("UTC%s%02d:%02d", m[1], hours, mins)
		}
		return time.FixedZone(label, offsetSec), nil
	}

	return nil, fmt.Errorf("unknown timezone: %s", tz)
}

// Loc returns the configured *time.Location, defaulting to time.UTC.
func (c Config) Loc() *time.Location {
	if c.Location != nil {
		return c.Location
	}
	if strings.TrimSpace(c.Timezone) != "" {
		if loc, err := ParseTimezone(c.Timezone); err == nil {
			return loc
		}
	}
	return time.UTC
}

// Now returns the current time in the configured timezone.
func (c Config) Now() time.Time {
	return time.Now().In(c.Loc())
}

// NowStr returns the current timestamp formatted as "YYYY-MM-DD HH:MM:SS" in the configured timezone.
func (c Config) NowStr() string {
	return c.Now().Format(TimeFormat)
}

// TodayStr returns today's date formatted as "YYYY-MM-DD" in the configured timezone.
func (c Config) TodayStr() string {
	return c.Now().Format("2006-01-02")
}

// DateSubStr returns today minus N days formatted as "YYYY-MM-DD" in the configured timezone.
func (c Config) DateSubStr(days int) string {
	return c.Now().AddDate(0, 0, -days).Format("2006-01-02")
}

// TimeSubStr returns now minus duration d formatted as "YYYY-MM-DD HH:MM:SS" in the configured timezone.
func (c Config) TimeSubStr(d time.Duration) string {
	return c.Now().Add(-d).Format(TimeFormat)
}
