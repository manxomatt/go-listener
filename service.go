package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type ServiceStats struct {
	GetRequests   uint64
	PostRequests  uint64
	AuthFailures  uint64
	GetCmdExec    uint64
	SetCmdExec    uint64
	UpdateCmdExec uint64
	Run1Min       uint64
	Run5Min       uint64
	Run30Min      uint64
	Run1H         uint64
	Run12H        uint64
	Errors        uint64
}

type ServiceHandler struct {
	db          *sql.DB
	cfg         Config
	notifier    *Notifier
	eventEngine *EventEngine
	stats       ServiceStats

	running1Min  atomic.Bool
	running5Min  atomic.Bool
	running30Min atomic.Bool
	running1H    atomic.Bool
	running12H   atomic.Bool

	mu       sync.RWMutex
	lastRuns map[string]string
	baseCtx  context.Context
	wg       sync.WaitGroup
}

func NewServiceHandler(db *sql.DB, cfg Config, notifier *Notifier, eventEngine *EventEngine) *ServiceHandler {
	return &ServiceHandler{
		db:          db,
		cfg:         cfg,
		notifier:    notifier,
		eventEngine: eventEngine,
		lastRuns:    make(map[string]string),
		baseCtx:     context.Background(),
	}
}

func (s *ServiceHandler) SetBaseContext(ctx context.Context) {
	if ctx != nil {
		s.baseCtx = ctx
	}
}

func (s *ServiceHandler) recordLastRun(name string) {
	s.mu.Lock()
	s.lastRuns[name] = s.cfg.NowStr()
	s.mu.Unlock()
}

func (s *ServiceHandler) Wait() {
	s.wg.Wait()
}

func (s *ServiceHandler) StatsSnapshot() map[string]interface{} {
	s.mu.RLock()
	lastCopy := make(map[string]string, len(s.lastRuns))
	for k, v := range s.lastRuns {
		lastCopy[k] = v
	}
	s.mu.RUnlock()

	return map[string]interface{}{
		"scheduler_enabled": s.cfg.EnableServiceScheduler,
		"get_requests":      atomic.LoadUint64(&s.stats.GetRequests),
		"post_requests":     atomic.LoadUint64(&s.stats.PostRequests),
		"auth_failures":     atomic.LoadUint64(&s.stats.AuthFailures),
		"get_cmd_exec":      atomic.LoadUint64(&s.stats.GetCmdExec),
		"set_cmd_exec":      atomic.LoadUint64(&s.stats.SetCmdExec),
		"update_cmd_exec":   atomic.LoadUint64(&s.stats.UpdateCmdExec),
		"run_1min":          atomic.LoadUint64(&s.stats.Run1Min),
		"run_5min":          atomic.LoadUint64(&s.stats.Run5Min),
		"run_30min":         atomic.LoadUint64(&s.stats.Run30Min),
		"run_1h":            atomic.LoadUint64(&s.stats.Run1H),
		"run_12h":           atomic.LoadUint64(&s.stats.Run12H),
		"errors":            atomic.LoadUint64(&s.stats.Errors),
		"last_runs":         lastCopy,
	}
}

// StartScheduler starts internal periodic tickers when ENABLE_SERVICE_SCHEDULER=true
func (s *ServiceHandler) StartScheduler(ctx context.Context) {
	if !s.cfg.EnableServiceScheduler {
		return
	}
	log.Println("[INFO] Internal Go service scheduler enabled (1m, 5m, 30m, 1h, 12h)")

	startLoop := func(name string, interval time.Duration, fn func(context.Context)) {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					fn(ctx)
				}
			}
		}()
	}

	startLoop("service_1min", 1*time.Minute, s.RunService1Min)
	startLoop("service_5min", 5*time.Minute, s.RunService5Min)
	startLoop("service_30min", 30*time.Minute, s.RunService30Min)
	startLoop("service_1h", 1*time.Hour, s.RunService1H)
	startLoop("service_12h", 12*time.Hour, s.RunService12H)
}

type servicePostPayload struct {
	Key    string      `json:"key"`
	Op     string      `json:"op"`
	IMEI   string      `json:"imei"`
	CmdID  FlexString  `json:"cmd_id"`
	Status FlexString  `json:"status"`
	ReHex  *FlexString `json:"re_hex"`
}

// ServeHTTP handles /server/s_service.php (both GET legacy endpoints and POST HW_KEY endpoints)
func (s *ServiceHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// 1. Check GET operations (legacy / mobile / SMS gateway app)
	if getOp := r.URL.Query().Get("op"); getOp != "" {
		atomic.AddUint64(&s.stats.GetRequests, 1)
		s.handleGetOp(ctx, w, r, getOp)
		return
	}

	// 2. POST JSON operations (protected by HW_KEY)
	atomic.AddUint64(&s.stats.PostRequests, 1)
	body, err := io.ReadAll(io.LimitReader(r.Body, 4*1024*1024))
	_ = r.Body.Close()
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	var payload servicePostPayload
	trimmedBody := bytes.TrimSpace(body)
	if len(trimmedBody) > 0 {
		if trimmedBody[0] == '{' {
			_ = json.Unmarshal(trimmedBody, &payload)
		}
		// Fallback to application/x-www-form-urlencoded (standard PHP $_POST from GPS-Server.exe)
		if payload.Key == "" && payload.Op == "" {
			if vals, parseErr := url.ParseQuery(string(trimmedBody)); parseErr == nil {
				payload.Key = vals.Get("key")
				payload.Op = vals.Get("op")
				payload.IMEI = vals.Get("imei")
				payload.CmdID = FlexString(vals.Get("cmd_id"))
				payload.Status = FlexString(vals.Get("status"))
				if vals.Has("re_hex") {
					v := FlexString(vals.Get("re_hex"))
					payload.ReHex = &v
				}
			}
		}
	}

	if strings.TrimSpace(s.cfg.HWKey) != strings.TrimSpace(payload.Key) {
		fails := atomic.AddUint64(&s.stats.AuthFailures, 1)
		if fails <= 5 || fails%100 == 0 {
			log.Printf("[WARN] s_service auth failure #%d: op=%q content_type=%q received_key_len=%d configured_key_len=%d",
				fails, payload.Op, r.Header.Get("Content-Type"), len(strings.TrimSpace(payload.Key)), len(strings.TrimSpace(s.cfg.HWKey)))
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("Incorrect hardware key."))
		return
	}

	switch payload.Op {
	case "get_cmd_exec":
		atomic.AddUint64(&s.stats.GetCmdExec, 1)
		s.handleGetCmdExec(ctx, w)
		return

	case "set_cmd_exec":
		atomic.AddUint64(&s.stats.SetCmdExec, 1)
		s.handleSetCmdExec(ctx, w, payload)
		return

	case "update_cmd_exec":
		atomic.AddUint64(&s.stats.UpdateCmdExec, 1)
		s.handleUpdateCmdExec(ctx, w, payload)
		return
	}

	// Non-blocking "OK" response for background ops (matching s_service.php ob_end_flush + Connection: close)
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Content-Length", "2")
	w.Header().Set("Connection", "close")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("OK"))
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}

	switch payload.Op {
	case "clear_object_history":
		imei := strings.ToUpper(strings.TrimSpace(payload.IMEI))
		if imei != "" {
			s.launchAsync(func(bgCtx context.Context) {
				s.ClearObjectHistory(bgCtx, imei)
			})
		}
	case "service_12h":
		s.launchAsync(s.RunService12H)
	case "service_1h":
		s.launchAsync(s.RunService1H)
	case "service_30min":
		s.launchAsync(s.RunService30Min)
	case "service_5min":
		s.launchAsync(s.RunService5Min)
	case "service_1min":
		s.launchAsync(s.RunService1Min)
	}
}

func (s *ServiceHandler) launchAsync(fn func(context.Context)) {
	parent := s.baseCtx
	if parent == nil {
		parent = context.Background()
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		bgCtx, cancel := context.WithTimeout(parent, 30*time.Minute)
		defer cancel()
		fn(bgCtx)
	}()
}

// =========================================================================
// GET Endpoints (Legacy / Mobile / SMS Gateway App)
// =========================================================================

func (s *ServiceHandler) handleGetOp(ctx context.Context, w http.ResponseWriter, r *http.Request, op string) {
	q := r.URL.Query()
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")

	switch op {
	case "sms_gateway_app":
		identifier := q.Get("identifier")
		if identifier == "" {
			return
		}
		format := strings.ToLower(q.Get("format"))
		rows, err := s.db.QueryContext(ctx,
			`SELECT CAST(dt_sms AS CHAR), number, message FROM gs_sms_gateway_app WHERE identifier=? ORDER BY dt_sms ASC`,
			identifier,
		)
		if err != nil {
			return
		}
		var jsonRes [][]string
		var rawBuf strings.Builder
		for rows.Next() {
			var dtSMS, number, msg sql.NullString
			if err := rows.Scan(&dtSMS, &number, &msg); err == nil {
				if format == "json" {
					jsonRes = append(jsonRes, []string{dtSMS.String, number.String, msg.String})
				} else {
					rawBuf.WriteString(dtSMS.String)
					rawBuf.WriteByte(30)
					rawBuf.WriteString(number.String)
					rawBuf.WriteByte(30)
					rawBuf.WriteString(msg.String)
					rawBuf.WriteByte(29)
				}
			}
		}
		_ = rows.Close()

		if format == "json" {
			if jsonRes == nil {
				jsonRes = [][]string{}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(jsonRes)
		} else {
			_, _ = w.Write([]byte(rawBuf.String()))
		}
		_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_sms_gateway_app WHERE identifier=?`, identifier)

	case "chat_new_messages":
		imei := q.Get("imei")
		var count int
		_ = s.db.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM gs_object_chat WHERE imei=? AND side='S' AND status=0`,
			imei,
		).Scan(&count)
		_, _ = s.db.ExecContext(ctx,
			`UPDATE gs_object_chat SET status=1 WHERE imei=? AND side='S' AND status=0`,
			imei,
		)
		_, _ = w.Write([]byte(strconv.Itoa(count)))

	case "tasks_new":
		imei := q.Get("imei")
		var count int
		_ = s.db.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM gs_object_tasks WHERE imei=? AND delivered=0`,
			imei,
		).Scan(&count)
		_, _ = s.db.ExecContext(ctx,
			`UPDATE gs_object_tasks SET delivered=1 WHERE imei=? AND delivered=0`,
			imei,
		)
		_, _ = w.Write([]byte(strconv.Itoa(count)))

	case "push_new_events":
		identifier := q.Get("identifier")
		var id int64
		err := s.db.QueryRowContext(ctx,
			`SELECT id FROM gs_push_queue WHERE identifier=? AND type='event' ORDER BY id DESC LIMIT 1`,
			identifier,
		).Scan(&id)
		if err != nil {
			_, _ = w.Write([]byte("0"))
		} else {
			_, _ = w.Write([]byte(strconv.FormatInt(id, 10)))
		}

	case "object_exists_system", "check_object_exists_system":
		imei := q.Get("imei")
		var count int
		_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM gs_objects WHERE imei=?`, imei).Scan(&count)
		if count >= 1 {
			_, _ = w.Write([]byte("1"))
		}

	case "cmd_exec_imei_get":
		imei := q.Get("imei")
		format := strings.ToLower(q.Get("format"))
		rows, err := s.db.QueryContext(ctx, `
			SELECT gs_objects.protocol, gs_object_cmd_exec.cmd_id, gs_object_cmd_exec.cmd
			FROM gs_objects
			INNER JOIN gs_object_cmd_exec ON gs_objects.imei = gs_object_cmd_exec.imei
			WHERE gs_object_cmd_exec.status='0' AND gs_object_cmd_exec.imei=?
			ORDER BY gs_object_cmd_exec.cmd_id ASC`,
			imei,
		)
		if err != nil {
			return
		}
		type cmdRow struct {
			protocol string
			cmdID    int64
			cmd      string
		}
		var list []cmdRow
		for rows.Next() {
			var cr cmdRow
			var proto, cmd sql.NullString
			if err := rows.Scan(&proto, &cr.cmdID, &cmd); err == nil {
				cr.protocol = proto.String
				cr.cmd = cmd.String
				list = append(list, cr)
			}
		}
		_ = rows.Close()

		if format == "json" {
			res := make([][]interface{}, 0, len(list))
			for _, cr := range list {
				res = append(res, []interface{}{strconv.FormatInt(cr.cmdID, 10), cr.cmd})
				_, _ = s.db.ExecContext(ctx, `UPDATE gs_object_cmd_exec SET status='1' WHERE cmd_id=?`, cr.cmdID)
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(res)
		} else {
			var buf strings.Builder
			for _, cr := range list {
				cmdText := cr.cmd
				if cr.protocol == "android" || cr.protocol == "iphone" {
					cmdText = strings.ReplaceAll(cmdText, "position_interval", "interval")
					cmdText = strings.ReplaceAll(cmdText, "command_interval", "cmd_interval")
				}
				buf.WriteString(strconv.FormatInt(cr.cmdID, 10))
				buf.WriteByte(30)
				buf.WriteString(cmdText)
				buf.WriteByte(29)
				_, _ = s.db.ExecContext(ctx, `UPDATE gs_object_cmd_exec SET status='1' WHERE cmd_id=?`, cr.cmdID)
			}
			_, _ = w.Write([]byte(buf.String()))
		}
	}
}

// =========================================================================
// POST Command Endpoints (get_cmd_exec, set_cmd_exec, update_cmd_exec)
// =========================================================================

type cmdExecItem struct {
	CmdID       int    `json:"cmd_id"`
	Protocol    string `json:"protocol"`
	NetProtocol string `json:"net_protocol"`
	IP          string `json:"ip"`
	Port        int    `json:"port"`
	IMEI        string `json:"imei"`
	Type        string `json:"type"`
	Cmd         string `json:"cmd"`
}

func (s *ServiceHandler) handleGetCmdExec(ctx context.Context, w http.ResponseWriter) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT gs_object_cmd_exec.cmd_id, gs_objects.protocol, gs_objects.net_protocol,
		       gs_objects.ip, gs_objects.port, gs_object_cmd_exec.imei,
		       gs_object_cmd_exec.type, gs_object_cmd_exec.cmd
		FROM gs_objects
		INNER JOIN gs_object_cmd_exec ON gs_objects.imei = gs_object_cmd_exec.imei
		WHERE gs_object_cmd_exec.status='0'
		ORDER BY gs_object_cmd_exec.cmd_id ASC`)
	result := make([]cmdExecItem, 0)
	if err == nil {
		defer rows.Close()
		for rows.Next() {
			var item cmdExecItem
			var proto, netProto, ip, portStr, imei, cmdType, cmd sql.NullString
			if err := rows.Scan(&item.CmdID, &proto, &netProto, &ip, &portStr, &imei, &cmdType, &cmd); err == nil {
				if proto.String == "android" || proto.String == "iphone" {
					continue
				}
				pInt, _ := strconv.Atoi(strings.TrimSpace(portStr.String))
				item.Protocol = proto.String
				item.NetProtocol = netProto.String
				item.IP = ip.String
				item.Port = pInt
				item.IMEI = imei.String
				item.Type = cmdType.String
				item.Cmd = cmd.String
				result = append(result, item)
			}
		}
	} else {
		atomic.AddUint64(&s.stats.Errors, 1)
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(result)
}

func (s *ServiceHandler) handleSetCmdExec(ctx context.Context, w http.ResponseWriter, p servicePostPayload) {
	if p.ReHex != nil {
		_, err := s.db.ExecContext(ctx,
			`UPDATE gs_object_cmd_exec SET status=?, re_hex=? WHERE cmd_id=?`,
			string(p.Status), string(*p.ReHex), string(p.CmdID),
		)
		if err != nil {
			atomic.AddUint64(&s.stats.Errors, 1)
		}
	} else {
		_, err := s.db.ExecContext(ctx,
			`UPDATE gs_object_cmd_exec SET status=? WHERE cmd_id=?`,
			string(p.Status), string(p.CmdID),
		)
		if err != nil {
			atomic.AddUint64(&s.stats.Errors, 1)
		}
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = w.Write([]byte("OK"))
}

func (s *ServiceHandler) handleUpdateCmdExec(ctx context.Context, w http.ResponseWriter, p servicePostPayload) {
	if p.ReHex != nil {
		_, err := s.db.ExecContext(ctx,
			`UPDATE gs_object_cmd_exec SET status=?, re_hex=? WHERE imei=? AND status='0'`,
			string(p.Status), strings.ToUpper(string(*p.ReHex)), p.IMEI,
		)
		if err != nil {
			atomic.AddUint64(&s.stats.Errors, 1)
		}
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = w.Write([]byte("OK"))
}

// ClearObjectHistory replicates clearObjectHistory($imei) from func/fn_common.php
func (s *ServiceHandler) ClearObjectHistory(ctx context.Context, imei string) {
	imei = strings.ToUpper(strings.TrimSpace(imei))
	if !IsAlnum(imei) {
		return
	}
	if s.cfg.NewTableStructure {
		_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_object_data WHERE imei=?`, imei)
	} else {
		_, _ = s.db.ExecContext(ctx, fmt.Sprintf("DELETE FROM gs_object_data_%s", imei))
	}
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_rilogbook_data WHERE imei=?`, imei)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_dtc_data WHERE imei=?`, imei)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_last_events_data WHERE imei=?`, imei)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_events_data WHERE imei=?`, imei)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_events_status WHERE imei=?`, imei)
	_, _ = s.db.ExecContext(ctx, `
		UPDATE gs_objects
		SET dt_server='0000-00-00 00:00:00',
		    dt_tracker='0000-00-00 00:00:00',
		    lat=0, lng=0, altitude=0, angle=0, speed=0, loc_valid=0, params='',
		    dt_last_stop='0000-00-00 00:00:00',
		    dt_last_idle='0000-00-00 00:00:00',
		    dt_last_move='0000-00-00 00:00:00'
		WHERE imei=?`, imei)
}

// =========================================================================
// Periodic Service Orchestrators (1min, 5min, 30min, 1h, 12h)
// =========================================================================

func (s *ServiceHandler) RunService1Min(ctx context.Context) {
	if !s.running1Min.CompareAndSwap(false, true) {
		return
	}
	defer s.running1Min.Store(false)
	atomic.AddUint64(&s.stats.Run1Min, 1)
	s.recordLastRun("service_1min")

	s.serviceClearCounters(ctx)
	s.serviceEvents(ctx)
	s.serviceWebhookQueue(ctx)
	s.serviceEmailQueue(ctx)
	s.serviceSMSHTTPQueue(ctx)
}

func (s *ServiceHandler) RunService5Min(ctx context.Context) {
	if !s.running5Min.CompareAndSwap(false, true) {
		return
	}
	defer s.running5Min.Store(false)
	atomic.AddUint64(&s.stats.Run5Min, 1)
	s.recordLastRun("service_5min")

	s.serviceMileageDaily(ctx)
	s.serviceCMDSchedule(ctx)
	s.serviceEventService(ctx)
	s.serviceDbBackup(ctx)
}

func (s *ServiceHandler) RunService30Min(ctx context.Context) {
	if !s.running30Min.CompareAndSwap(false, true) {
		return
	}
	defer s.running30Min.Store(false)
	atomic.AddUint64(&s.stats.Run30Min, 1)
	s.recordLastRun("service_30min")

	if s.cfg.ReportsSchedule {
		s.serviceSendReportDaily(ctx)
		s.serviceSendReportWeekly(ctx)
	}
}

func (s *ServiceHandler) RunService1H(ctx context.Context) {
	if !s.running1H.CompareAndSwap(false, true) {
		return
	}
	defer s.running1H.Store(false)
	atomic.AddUint64(&s.stats.Run1H, 1)
	s.recordLastRun("service_1h")

	s.serviceCheckAccountDateLimit(ctx)
	s.serviceCheckObjectDateLimit(ctx)
}

func (s *ServiceHandler) RunService12H(ctx context.Context) {
	if !s.running12H.CompareAndSwap(false, true) {
		return
	}
	defer s.running12H.Store(false)
	atomic.AddUint64(&s.stats.Run12H, 1)
	s.recordLastRun("service_12h")

	s.serviceClearVarious(ctx)
	s.serviceClearHistory(ctx)
	s.serviceServerCleanup(ctx)
}

// =========================================================================
// Service 1 Minute Jobs
// =========================================================================

func (s *ServiceHandler) serviceClearCounters(ctx context.Context) {
	today := s.cfg.TodayStr()
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM gs_users WHERE dt_usage_d < ?`, today)
	if err != nil {
		return
	}
	var userIDs []int
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err == nil {
			userIDs = append(userIDs, id)
		}
	}
	_ = rows.Close()

	for _, uid := range userIDs {
		_, _ = s.db.ExecContext(ctx,
			`UPDATE gs_users SET usage_email_daily_cnt=0, usage_sms_daily_cnt=0, usage_api_daily_cnt=0, dt_usage_d=? WHERE id=?`,
			today, uid,
		)
		_, _ = s.db.ExecContext(ctx,
			`INSERT INTO gs_user_usage (user_id, dt_usage, login, email, sms, api) VALUES (?, ?, 0, 0, 0, 0)`,
			uid, today,
		)
	}
}

func (s *ServiceHandler) serviceEvents(ctx context.Context) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT imei, CAST(dt_server AS CHAR), CAST(dt_tracker AS CHAR),
		       lat, lng, altitude, angle, speed, loc_valid, params,
		       CAST(dt_last_stop AS CHAR), CAST(dt_last_idle AS CHAR), CAST(dt_last_move AS CHAR)
		FROM gs_objects
		WHERE dt_server > ?`, s.cfg.DateSubStr(1))
	if err != nil {
		return
	}

	var locs []EventLoc
	for rows.Next() {
		var el EventLoc
		var dtSrv, dtTrk, paramsStr, dtStop, dtIdle, dtMove sql.NullString
		var lat, lng, alt, angle, speed sql.NullFloat64
		var locValid sql.NullInt64
		if err := rows.Scan(&el.IMEI, &dtSrv, &dtTrk, &lat, &lng, &alt, &angle, &speed, &locValid, &paramsStr, &dtStop, &dtIdle, &dtMove); err == nil {
			el.DtServer = dtSrv.String
			el.DtTracker = dtTrk.String
			el.Lat = lat.Float64
			el.Lng = lng.Float64
			el.Altitude = alt.Float64
			el.Angle = angle.Float64
			el.Speed = speed.Float64
			el.LocValid = int(locValid.Int64)
			el.Params = ParseParamsString(paramsStr.String)
			el.DtLastStop = dtStop.String
			el.DtLastIdle = dtIdle.String
			el.DtLastMove = dtMove.String
			locs = append(locs, el)
		}
	}
	_ = rows.Close()

	if len(locs) == 0 {
		return
	}

	// Process concurrently with bounded worker pool (max 8)
	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for _, loc := range locs {
		select {
		case <-ctx.Done():
			break
		case sem <- struct{}{}:
		}
		wg.Add(1)
		go func(l EventLoc) {
			defer wg.Done()
			defer func() { <-sem }()
			s.eventEngine.CheckEvents(ctx, l, nil, false, false, true)
		}(loc)
	}
	wg.Wait()
}

func (s *ServiceHandler) serviceWebhookQueue(ctx context.Context) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, webhook_url FROM gs_webhook_queue ORDER BY dt_webhook ASC`)
	if err != nil {
		return
	}
	type item struct {
		id  int64
		url string
	}
	var list []item
	for rows.Next() {
		var it item
		var u sql.NullString
		if err := rows.Scan(&it.id, &u); err == nil {
			it.url = u.String
			list = append(list, it)
		}
	}
	_ = rows.Close()

	for _, it := range list {
		_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_webhook_queue WHERE id=?`, it.id)
		s.notifier.SendWebhook(ctx, it.url)
	}
}

func (s *ServiceHandler) serviceEmailQueue(ctx context.Context) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, email, subject, message, no_reply FROM gs_email_queue ORDER BY dt_email ASC`)
	if err != nil {
		return
	}
	type item struct {
		id      int64
		email   string
		subject string
		message string
		noReply bool
	}
	var list []item
	for rows.Next() {
		var it item
		var email, subj, msg, nr sql.NullString
		if err := rows.Scan(&it.id, &email, &subj, &msg, &nr); err == nil {
			it.email = email.String
			it.subject = subj.String
			it.message = msg.String
			it.noReply = nr.String != "" && nr.String != "0" && strings.ToLower(nr.String) != "false"
			list = append(list, it)
		}
	}
	_ = rows.Close()

	for _, it := range list {
		_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_email_queue WHERE id=?`, it.id)
		if _, err := s.notifier.SendEmail(it.email, it.subject, it.message, it.noReply, "", nil); err != nil {
			log.Printf("[WARN] serviceEmailQueue id=%d to=%s err: %v", it.id, it.email, err)
		}
	}
}

func (s *ServiceHandler) serviceSMSHTTPQueue(ctx context.Context) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, gateway_url, filter, number, message FROM gs_sms_queue ORDER BY dt_sms ASC`)
	if err != nil {
		return
	}
	type item struct {
		id         int64
		gatewayURL string
		filter     string
		number     string
		message    string
	}
	var list []item
	for rows.Next() {
		var it item
		var gw, flt, num, msg sql.NullString
		if err := rows.Scan(&it.id, &gw, &flt, &num, &msg); err == nil {
			it.gatewayURL = gw.String
			it.filter = flt.String
			it.number = num.String
			it.message = msg.String
			list = append(list, it)
		}
	}
	_ = rows.Close()

	for _, it := range list {
		_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_sms_queue WHERE id=?`, it.id)
		s.notifier.SendSMSHTTP(ctx, it.gatewayURL, it.filter, it.number, it.message)
	}
}

// =========================================================================
// Service 5 Minutes Jobs
// =========================================================================

func (s *ServiceHandler) serviceMileageDaily(ctx context.Context) {
	now := s.cfg.Now()
	today := now.Format("2006-01-02")
	rows, err := s.db.QueryContext(ctx, `
		SELECT imei, mileage_1, mileage_2, mileage_3, mileage_4
		FROM gs_objects
		WHERE dt_mileage < ?`, today)
	if err != nil {
		return
	}
	type objMileage struct {
		imei               string
		m1, m2, m3, m4     float64
	}
	var list []objMileage
	for rows.Next() {
		var om objMileage
		var m1, m2, m3, m4 sql.NullFloat64
		if err := rows.Scan(&om.imei, &m1, &m2, &m3, &m4); err == nil {
			om.m1, om.m2, om.m3, om.m4 = m1.Float64, m2.Float64, m3.Float64, m4.Float64
			list = append(list, om)
		}
	}
	_ = rows.Close()

	nowStr := now.Format(TimeFormat)
	todayMidnight := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)

	for _, om := range list {
		var userID int
		err := s.db.QueryRowContext(ctx, `
			SELECT gs_users.id
			FROM gs_users
			INNER JOIN gs_user_objects ON gs_users.id = gs_user_objects.user_id
			WHERE gs_user_objects.imei=? LIMIT 1`, om.imei).Scan(&userID)
		if err != nil {
			continue
		}

		dt := s.notifier.ConvUserIDTimezone(ctx, userID, nowStr)
		if tUser, ok := ParseTrackerTime(dt); ok && tUser.Before(todayMidnight) {
			continue
		}

		_, _ = s.db.ExecContext(ctx, `
			UPDATE gs_objects
			SET mileage_1=0, mileage_2=?, mileage_3=?, mileage_4=?, mileage_5=?, dt_mileage=?
			WHERE imei=?`,
			om.m1, om.m2, om.m3, om.m4, nowStr, om.imei,
		)
	}
}

func (s *ServiceHandler) serviceCMDSchedule(ctx context.Context) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT cmd_id, user_id, name, active, exact_time, CAST(exact_time_dt AS CHAR),
		       day_time, CAST(dt_schedule_e AS CHAR), CAST(dt_schedule_d AS CHAR),
		       imei, gateway, type, cmd
		FROM gs_user_cmd_schedule
		WHERE active='true'`)
	if err != nil {
		return
	}
	type schedRow struct {
		cmdID       int
		userID      int
		name        string
		exactTime   string
		exactTimeDt string
		dayTime     string
		dtSchedE    string
		dtSchedD    string
		imeiCSV     string
		gateway     string
		cmdType     string
		cmd         string
	}
	var list []schedRow
	for rows.Next() {
		var sr schedRow
		var name, active, exactTime, exactDt, dayTime, dtE, dtD, imei, gw, ct, cmd sql.NullString
		if err := rows.Scan(&sr.cmdID, &sr.userID, &name, &active, &exactTime, &exactDt, &dayTime, &dtE, &dtD, &imei, &gw, &ct, &cmd); err == nil {
			sr.name = name.String
			sr.exactTime = exactTime.String
			sr.exactTimeDt = exactDt.String
			sr.dayTime = dayTime.String
			sr.dtSchedE = dtE.String
			sr.dtSchedD = dtD.String
			sr.imeiCSV = imei.String
			sr.gateway = gw.String
			sr.cmdType = ct.String
			sr.cmd = cmd.String
			list = append(list, sr)
		}
	}
	_ = rows.Close()

	nowStr := s.cfg.NowStr()
	dayKeys := []string{"sun", "mon", "tue", "wed", "thu", "fri", "sat"}

	dispatchAll := func(sr schedRow) {
		for _, rawIMEI := range strings.Split(sr.imeiCSV, ",") {
			imei := strings.TrimSpace(rawIMEI)
			if imei == "" {
				continue
			}
			if sr.gateway == "gprs" {
				s.notifier.SendObjectGPRSCommand(ctx, sr.userID, imei, sr.name, sr.cmdType, sr.cmd)
			} else if sr.gateway == "sms" {
				s.notifier.SendObjectSMSCommand(ctx, sr.userID, imei, sr.name, sr.cmd)
			}
		}
	}

	for _, sr := range list {
		currDtStr := s.notifier.ConvUserIDTimezone(ctx, sr.userID, nowStr)
		tCurr, okCurr := ParseTrackerTime(currDtStr)
		if !okCurr {
			continue
		}

		if sr.exactTime == "true" {
			tExact, okExact := ParseTrackerTime(sr.exactTimeDt)
			if !okExact {
				continue
			}
			tSchedE := ParseUnixOrZero(sr.dtSchedE)
			if tSchedE < tExact.Unix() && tExact.Unix() <= tCurr.Unix() {
				dispatchAll(sr)
				_, _ = s.db.ExecContext(ctx, `UPDATE gs_user_cmd_schedule SET dt_schedule_e=? WHERE cmd_id=?`, currDtStr, sr.cmdID)
			}
			continue
		}

		var dtMap map[string]interface{}
		if err := json.Unmarshal([]byte(sr.dayTime), &dtMap); err != nil || dtMap == nil {
			continue
		}
		dow := int(tCurr.Weekday())
		key := dayKeys[dow]
		if !jsonBool(dtMap[key]) {
			continue
		}
		timeStr := fmt.Sprintf("%v", dtMap[key+"_time"])
		schedMin, okTime := parseHHMM(timeStr)
		if !okTime {
			continue
		}

		alreadyRanToday := false
		if tSchedD, okD := ParseTrackerTime(sr.dtSchedD); okD {
			if int(tSchedD.Weekday()) == dow {
				alreadyRanToday = true
			}
		}
		if !alreadyRanToday {
			curMin := tCurr.Hour()*60 + tCurr.Minute()
			if schedMin <= curMin {
				dispatchAll(sr)
				_, _ = s.db.ExecContext(ctx, `UPDATE gs_user_cmd_schedule SET dt_schedule_d=? WHERE cmd_id=?`, currDtStr, sr.cmdID)
			}
		}
	}
}

func (s *ServiceHandler) serviceEventService(ctx context.Context) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT event_id, user_id, type, name, active,
		       duration_from_last_event, duration_from_last_event_minutes,
		       week_days, day_time, imei, checked_value,
		       route_trigger, zone_trigger, routes, zones,
		       notify_system, notify_push, notify_email, notify_email_address,
		       notify_sms, notify_sms_number, email_template_id, sms_template_id,
		       notify_arrow, notify_arrow_color, notify_ohc, notify_ohc_color,
		       webhook_send, webhook_url, cmd_send, cmd_gateway, cmd_type, cmd_string
		FROM gs_user_events
		WHERE type='service' AND active='true'`)
	if err != nil {
		return
	}
	var events []UserEventRow
	for rows.Next() {
		if ed, ok := scanUserEventRow(rows); ok {
			events = append(events, ed)
		}
	}
	_ = rows.Close()

	now := s.cfg.Now()
	todayDate := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)

	for _, ed := range events {
		ud, ok := s.eventEngine.getEventUser(ctx, ed.UserID)
		if !ok {
			continue
		}

		imeiSet := make(map[string]struct{})
		for _, part := range strings.Split(ed.IMEI, ",") {
			p := strings.ToUpper(strings.TrimSpace(part))
			if p != "" {
				imeiSet[p] = struct{}{}
			}
		}

		objRows, err := s.db.QueryContext(ctx, `
			SELECT gs_objects.imei, gs_user_objects.user_id, gs_objects.active, gs_objects.name,
			       gs_objects.model, gs_objects.vin, gs_objects.plate_number, gs_objects.sim_number,
			       gs_user_objects.driver_id, gs_user_objects.trailer_id,
			       gs_objects.odometer, gs_objects.engine_hours,
			       gs_objects.lat, gs_objects.lng, gs_objects.altitude, gs_objects.angle, gs_objects.speed,
			       gs_objects.loc_valid, gs_objects.params
			FROM gs_objects
			INNER JOIN gs_user_objects ON gs_objects.imei = gs_user_objects.imei
			WHERE gs_user_objects.user_id=?`, ed.UserID)
		if err != nil {
			continue
		}
		type objWithLoc struct {
			od  EventObjectRow
			loc EventLoc
		}
		var objs []objWithLoc
		for objRows.Next() {
			var item objWithLoc
			var active, name, model, vin, plate, sim, paramsStr sql.NullString
			var driverID, trailerID, engHours, locValid sql.NullInt64
			var odo, lat, lng, alt, angle, speed sql.NullFloat64
			if err := objRows.Scan(
				&item.od.IMEI, &item.od.UserID, &active, &name,
				&model, &vin, &plate, &sim,
				&driverID, &trailerID,
				&odo, &engHours,
				&lat, &lng, &alt, &angle, &speed, &locValid, &paramsStr,
			); err == nil {
				if _, matched := imeiSet[strings.ToUpper(item.od.IMEI)]; !matched {
					continue
				}
				item.od.Active = active.String
				item.od.Name = name.String
				item.od.Model = model.String
				item.od.VIN = vin.String
				item.od.PlateNumber = plate.String
				item.od.SimNumber = sim.String
				item.od.DriverID = int(driverID.Int64)
				item.od.TrailerID = int(trailerID.Int64)
				item.od.Odometer = odo.Float64
				item.od.EngineHours = engHours.Int64

				nowStr := s.cfg.NowStr()
				item.loc = EventLoc{
					IMEI:      item.od.IMEI,
					DtServer:  nowStr,
					DtTracker: nowStr,
					Lat:       lat.Float64,
					Lng:       lng.Float64,
					Altitude:  alt.Float64,
					Angle:     angle.Float64,
					Speed:     speed.Float64,
					LocValid:  int(locValid.Int64),
					Params:    ParseParamsString(paramsStr.String),
				}
				objs = append(objs, item)
			}
		}
		_ = objRows.Close()

		for _, item := range objs {
			svcRows, err := s.db.QueryContext(ctx, `
				SELECT service_id, name, odo, odo_interval, odo_last, odo_left, odo_left_num,
				       engh, engh_interval, engh_last, engh_left, engh_left_num,
				       days, days_interval, CAST(days_last AS CHAR), days_left, days_left_num,
				       update_last, notify_service_expire
				FROM gs_object_services WHERE imei=?`, item.od.IMEI)
			if err != nil {
				continue
			}
			type svcRow struct {
				serviceID           int
				name                string
				odo, odoLeft        string
				odoInterval         float64
				odoLast             float64
				odoLeftNum          float64
				engh, enghLeft      string
				enghInterval        float64
				enghLast            float64
				enghLeftNum         float64
				days, daysLeft      string
				daysInterval        int
				daysLast            string
				daysLeftNum         int
				updateLast          string
				notifyServiceExpire string
			}
			var svcs []svcRow
			for svcRows.Next() {
				var sr svcRow
				var name, odo, odoLeft, engh, enghLeft, days, daysLeft, daysLast, updLast, notifyExp sql.NullString
				var odoInt, odoL, odoLNum, enghInt, enghL, enghLNum sql.NullFloat64
				var daysInt, daysLNum sql.NullInt64
				if err := svcRows.Scan(
					&sr.serviceID, &name, &odo, &odoInt, &odoL, &odoLeft, &odoLNum,
					&engh, &enghInt, &enghL, &enghLeft, &enghLNum,
					&days, &daysInt, &daysLast, &daysLeft, &daysLNum,
					&updLast, &notifyExp,
				); err == nil {
					sr.name = name.String
					sr.odo, sr.odoLeft = odo.String, odoLeft.String
					sr.odoInterval, sr.odoLast, sr.odoLeftNum = odoInt.Float64, odoL.Float64, odoLNum.Float64
					sr.engh, sr.enghLeft = engh.String, enghLeft.String
					sr.enghInterval, sr.enghLast, sr.enghLeftNum = enghInt.Float64, enghL.Float64, enghLNum.Float64
					sr.days, sr.daysLeft = days.String, daysLeft.String
					sr.daysInterval, sr.daysLast, sr.daysLeftNum = int(daysInt.Int64), daysLast.String, int(daysLNum.Int64)
					sr.updateLast = updLast.String
					sr.notifyServiceExpire = notifyExp.String
					svcs = append(svcs, sr)
				}
			}
			_ = svcRows.Close()

			for _, sr := range svcs {
				triggered := false

				if sr.odo == "true" && sr.odoLeft == "true" {
					odometer := math.Floor(item.od.Odometer)
					odoDiff := sr.odoInterval - (odometer - sr.odoLast)
					if odoDiff <= sr.odoLeftNum {
						triggered = true
						if sr.updateLast == "true" {
							_, _ = s.db.ExecContext(ctx,
								`UPDATE gs_object_services SET odo_last = odo_last + ? WHERE service_id=?`,
								sr.odoInterval, sr.serviceID,
							)
						}
					}
				}

				if sr.engh == "true" && sr.enghLeft == "true" {
					engHours := math.Floor(float64(item.od.EngineHours) / 3600.0)
					enghDiff := sr.enghInterval - (engHours - sr.enghLast)
					if enghDiff <= sr.enghLeftNum {
						triggered = true
						if sr.updateLast == "true" {
							_, _ = s.db.ExecContext(ctx,
								`UPDATE gs_object_services SET engh_last = engh_last + ? WHERE service_id=?`,
								sr.enghInterval, sr.serviceID,
							)
						}
					}
				}

				if sr.days == "true" && sr.daysLeft == "true" {
					if tLast, err := time.Parse("2006-01-02", strings.TrimSpace(sr.daysLast)); err == nil {
						elapsedDays := int(math.Floor(todayDate.Sub(tLast).Hours() / 24.0))
						daysDiff := sr.daysInterval - elapsedDays
						if daysDiff <= sr.daysLeftNum {
							triggered = true
							if sr.updateLast == "true" {
								newLast := tLast.AddDate(0, 0, sr.daysInterval).Format("2006-01-02")
								_, _ = s.db.ExecContext(ctx,
									`UPDATE gs_object_services SET days_last=? WHERE service_id=?`,
									newLast, sr.serviceID,
								)
							}
						}
					}
				}

				if triggered {
					if sr.notifyServiceExpire != "true" || sr.updateLast == "true" {
						if sr.updateLast != "true" {
							_, _ = s.db.ExecContext(ctx,
								`UPDATE gs_object_services SET notify_service_expire='true' WHERE service_id=?`,
								sr.serviceID,
							)
						}
						edCopy := ed
						edCopy.EventDesc = sr.name
						s.eventEngine.EventNotify(ctx, edCopy, ud, item.od, item.loc)
					}
				} else {
					_, _ = s.db.ExecContext(ctx,
						`UPDATE gs_object_services SET notify_service_expire='false' WHERE service_id=?`,
						sr.serviceID,
					)
				}
			}
		}
	}
}

func (s *ServiceHandler) serviceDbBackup(ctx context.Context) {
	email := strings.TrimSpace(s.cfg.DBBackupEmail)
	if email == "" || !s.cfg.EmailSMTP {
		return
	}

	now := s.cfg.Now()
	dtSendStr := now.Format("2006-01-02") + " " + s.cfg.DBBackupTime + ":00"
	tSend, okSend := ParseTimeInLocation(dtSendStr, s.cfg.Loc())
	if !okSend {
		return
	}

	var lastVal sql.NullString
	err := s.db.QueryRowContext(ctx, "SELECT `value` FROM gs_system WHERE `key`='DB_BACKUP_TIME_LAST' LIMIT 1").Scan(&lastVal)
	hasRow := err == nil
	if hasRow {
		tLast, okLast := ParseTimeInLocation(lastVal.String, s.cfg.Loc())
		if okLast && !tLast.Before(tSend) {
			return
		}
		if now.Before(tSend) {
			return
		}
	}

	rows, err := s.db.QueryContext(ctx, "SHOW TABLES")
	if err != nil {
		return
	}
	var tables []string
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err == nil {
			tables = append(tables, t)
		}
	}
	_ = rows.Close()

	excludedSubstrs := []string{
		"gs_dtc_data", "gs_geocoder_cache", "gs_objects_unused", "gs_object_chat",
		"gs_object_cmd_exec", "gs_object_data", "gs_object_img", "gs_rilogbook_data",
		"gs_sms_gateway_app", "gs_user_account_recover", "gs_user_last_events_data",
		"gs_user_events_data", "gs_user_events_status", "gs_user_failed_logins",
		"gs_user_reports_generated", "gs_user_usage",
	}
	isExcluded := func(tbl string) bool {
		low := strings.ToLower(tbl)
		for _, sub := range excludedSubstrs {
			if strings.Contains(low, sub) {
				return true
			}
		}
		return false
	}

	var dump bytes.Buffer
	for _, table := range tables {
		var tblName, createSQL string
		if err := s.db.QueryRowContext(ctx, "SHOW CREATE TABLE `"+table+"`").Scan(&tblName, &createSQL); err != nil {
			continue
		}
		dump.WriteString(createSQL)
		dump.WriteString(";\n")

		if !isExcluded(table) {
			dump.WriteString("\n")
			dRows, err := s.db.QueryContext(ctx, "SELECT * FROM `"+table+"`")
			if err == nil {
				cols, _ := dRows.Columns()
				vals := make([]sql.NullString, len(cols))
				ptrs := make([]interface{}, len(cols))
				for i := range vals {
					ptrs[i] = &vals[i]
				}
				for dRows.Next() {
					if err := dRows.Scan(ptrs...); err == nil {
						dump.WriteString("INSERT INTO ")
						dump.WriteString(table)
						dump.WriteString(" VALUES(")
						for j, v := range vals {
							if j > 0 {
								dump.WriteByte(',')
							}
							if v.Valid {
								escaped := escapeSQLString(v.String)
								dump.WriteByte('"')
								dump.WriteString(escaped)
								dump.WriteByte('"')
							} else {
								dump.WriteString(`""`)
							}
						}
						dump.WriteString(");\n")
					}
				}
				_ = dRows.Close()
			}
		}
		dump.WriteString("\n")
	}

	tpl := s.notifier.GetDefaultTemplate(ctx, "database_backup", "english")
	replacer := strings.NewReplacer("%SERVER_NAME%", s.cfg.ServerName, "%URL_SHOP%", s.cfg.URLShop)
	subj := replacer.Replace(tpl.Subject)
	msg := replacer.Replace(tpl.Message)

	if sent, err := s.notifier.SendEmail(email, subj, msg, false, "database_backup.sql", dump.Bytes()); err == nil && sent > 0 {
		nowStr := s.cfg.NowStr()
		if hasRow {
			_, _ = s.db.ExecContext(ctx, "UPDATE gs_system SET `value`=? WHERE `key`='DB_BACKUP_TIME_LAST'", nowStr)
		} else {
			_, _ = s.db.ExecContext(ctx, "INSERT INTO gs_system (`key`, `value`) VALUES ('DB_BACKUP_TIME_LAST', ?)", nowStr)
		}
	}
}

func escapeSQLString(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, `'`, `\'`, "\x00", `\0`)
	return r.Replace(s)
}

// =========================================================================
// Service 30 Minutes Jobs (Scheduled Reports)
// =========================================================================

type scheduledReport struct {
	reportID             int
	userID               int
	email                string
	name                 string
	repType              string
	ignoreEmpty          string
	format               string
	showCoordinates      string
	showAddresses        string
	zonesAddresses       string
	stopDuration         string
	speedLimit           string
	imei                 string
	zoneIDs              string
	sensorNames          string
	dataItems            string
	other                string
	dtf                  string
	dtt                  string
}

func (s *ServiceHandler) serviceSendReportDaily(ctx context.Context) {
	s.runScheduledReports(ctx, "daily")
}

func (s *ServiceHandler) serviceSendReportWeekly(ctx context.Context) {
	s.runScheduledReports(ctx, "weekly")
}

func (s *ServiceHandler) runScheduledReports(ctx context.Context, mode string) {
	now := s.cfg.Now()
	var q string
	var cutoff string
	if mode == "weekly" {
		cutoff = now.AddDate(0, 0, -6).Format("2006-01-02")
		q = `SELECT report_id, user_id, schedule_email_address, name, type, ignore_empty_reports,
		            format, show_coordinates, show_addresses, zones_addresses, stop_duration,
		            speed_limit, imei, zone_ids, sensor_names, data_items, other
		     FROM gs_user_reports
		     WHERE schedule_period LIKE '%w%' AND dt_schedule_w < ?`
	} else {
		cutoff = now.Format("2006-01-02")
		q = `SELECT report_id, user_id, schedule_email_address, name, type, ignore_empty_reports,
		            format, show_coordinates, show_addresses, zones_addresses, stop_duration,
		            speed_limit, imei, zone_ids, sensor_names, data_items, other
		     FROM gs_user_reports
		     WHERE schedule_period LIKE '%d%' AND dt_schedule_d < ?`
	}

	rows, err := s.db.QueryContext(ctx, q, cutoff)
	if err != nil {
		return
	}
	var all []scheduledReport
	for rows.Next() {
		var r scheduledReport
		var email, name, repType, ignEmpty, format, showCoord, showAddr, zoneAddr sql.NullString
		var stopDur, speedLim, imei, zoneIDs, sensorNames, dataItems, other sql.NullString
		if err := rows.Scan(
			&r.reportID, &r.userID, &email, &name, &repType, &ignEmpty,
			&format, &showCoord, &showAddr, &zoneAddr, &stopDur,
			&speedLim, &imei, &zoneIDs, &sensorNames, &dataItems, &other,
		); err == nil {
			r.email = email.String
			r.name = name.String
			r.repType = repType.String
			r.ignoreEmpty = ignEmpty.String
			r.format = format.String
			r.showCoordinates = showCoord.String
			r.showAddresses = showAddr.String
			r.zonesAddresses = zoneAddr.String
			r.stopDuration = stopDur.String
			r.speedLimit = speedLim.String
			r.imei = imei.String
			r.zoneIDs = zoneIDs.String
			r.sensorNames = sensorNames.String
			r.dataItems = dataItems.String
			r.other = other.String
			all = append(all, r)
		}
	}
	_ = rows.Close()

	nowStr := now.Format(TimeFormat)
	todayMidnight := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)

	var batch []scheduledReport
	for _, r := range all {
		dt := s.notifier.ConvUserIDTimezone(ctx, r.userID, nowStr)
		if tUser, ok := ParseTrackerTime(dt); ok && tUser.Before(todayMidnight) {
			continue
		}

		if mode == "weekly" {
			// Previous week's Monday to this week's Monday
			offsetToMonday := (int(now.Weekday()) + 6) % 7
			thisMonday := todayMidnight.AddDate(0, 0, -offsetToMonday)
			prevMonday := thisMonday.AddDate(0, 0, -7)
			r.dtf = prevMonday.Format("2006-01-02") + " 00:00:00"
			r.dtt = thisMonday.Format("2006-01-02") + " 00:00:00"
			dtSchedW := thisMonday.Format("2006-01-02") + " 00:00:00"
			if _, err := s.db.ExecContext(ctx, `UPDATE gs_user_reports SET dt_schedule_w=? WHERE report_id=?`, dtSchedW, r.reportID); err == nil {
				batch = append(batch, r)
			}
		} else {
			r.dtf = todayMidnight.AddDate(0, 0, -1).Format("2006-01-02") + " 00:00:00"
			r.dtt = todayMidnight.Format("2006-01-02") + " 00:00:00"
			if _, err := s.db.ExecContext(ctx, `UPDATE gs_user_reports SET dt_schedule_d=? WHERE report_id=?`, nowStr, r.reportID); err == nil {
				batch = append(batch, r)
			}
		}

		if len(batch) >= 5 {
			s.dispatchReportBatch(ctx, batch)
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		s.dispatchReportBatch(ctx, batch)
	}
}

func (s *ServiceHandler) dispatchReportBatch(ctx context.Context, reports []scheduledReport) {
	if s.cfg.URLRoot == "" {
		return
	}
	targetURL := s.cfg.URLRoot + "/func/fn_reports.gen.php"
	var wg sync.WaitGroup
	for _, rep := range reports {
		wg.Add(1)
		go func(r scheduledReport) {
			defer wg.Done()
			form := url.Values{}
			form.Set("cmd", "report")
			form.Set("schedule", "1")
			form.Set("user_id", strconv.Itoa(r.userID))
			form.Set("email", r.email)
			form.Set("name", r.name)
			form.Set("type", r.repType)
			form.Set("ignore_empty_reports", r.ignoreEmpty)
			form.Set("format", r.format)
			form.Set("show_coordinates", r.showCoordinates)
			form.Set("show_addresses", r.showAddresses)
			form.Set("zones_addresses", r.zonesAddresses)
			form.Set("stop_duration", r.stopDuration)
			form.Set("speed_limit", r.speedLimit)
			form.Set("imei", r.imei)
			form.Set("zone_ids", r.zoneIDs)
			form.Set("sensor_names", r.sensorNames)
			form.Set("data_items", r.dataItems)
			form.Set("other", r.other)
			form.Set("dtf", r.dtf)
			form.Set("dtt", r.dtt)

			reqCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
			defer cancel()
			req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, targetURL, strings.NewReader(form.Encode()))
			if err != nil {
				return
			}
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			resp, err := s.notifier.httpClient.Do(req)
			if err != nil {
				log.Printf("[WARN] dispatchReportBatch report_id=%d err: %v", r.reportID, err)
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}(rep)
	}
	wg.Wait()
}

// =========================================================================
// Service 1 Hour Jobs (Account & Object Expiry)
// =========================================================================

func (s *ServiceHandler) serviceCheckAccountDateLimit(ctx context.Context) {
	now := s.cfg.Now()
	_, _ = s.db.ExecContext(ctx, `UPDATE gs_users SET active='false' WHERE account_expire='true' AND account_expire_dt <= ?`, now.Format("2006-01-02"))

	if !s.cfg.NotifyAccountExpire {
		return
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT id, account_expire, CAST(account_expire_dt AS CHAR), email, language, notify_account_expire
		FROM gs_users
		WHERE account_expire='true'`)
	if err != nil {
		return
	}
	type uRow struct {
		id         int
		expireDt   string
		email      string
		lang       string
		notifySent string
	}
	var users []uRow
	for rows.Next() {
		var u uRow
		var exp, expDt, email, lang, notif sql.NullString
		if err := rows.Scan(&u.id, &exp, &expDt, &email, &lang, &notif); err == nil {
			u.expireDt = expDt.String
			u.email = email.String
			u.lang = lang.String
			u.notifySent = notif.String
			users = append(users, u)
		}
	}
	_ = rows.Close()

	todayDate := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	for _, u := range users {
		tExp, err := time.Parse("2006-01-02", strings.TrimSpace(u.expireDt))
		if err != nil {
			continue
		}
		days := tExp.Sub(todayDate).Hours() / 24.0
		if days <= float64(s.cfg.NotifyAccountExpirePeriod) {
			if u.notifySent != "true" {
				tpl := s.notifier.GetDefaultTemplate(ctx, "expiring_account", u.lang)
				replacer := strings.NewReplacer("%SERVER_NAME%", s.cfg.ServerName, "%URL_SHOP%", s.cfg.URLShop)
				if sent, err := s.notifier.SendEmail(u.email, replacer.Replace(tpl.Subject), replacer.Replace(tpl.Message), false, "", nil); err == nil && sent > 0 {
					_, _ = s.db.ExecContext(ctx, `UPDATE gs_users SET notify_account_expire='true' WHERE id=?`, u.id)
				}
			}
		} else {
			_, _ = s.db.ExecContext(ctx, `UPDATE gs_users SET notify_account_expire='false' WHERE id=?`, u.id)
		}
	}
}

func (s *ServiceHandler) serviceCheckObjectDateLimit(ctx context.Context) {
	now := s.cfg.Now()
	_, _ = s.db.ExecContext(ctx, `UPDATE gs_objects SET active='false' WHERE active='true' AND object_expire='true' AND object_expire_dt <= ?`, now.Format("2006-01-02"))

	if !s.cfg.NotifyObjExpire {
		return
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT id, email, language, notify_object_expire
		FROM gs_users
		WHERE privileges NOT LIKE '%subuser%'`)
	if err != nil {
		return
	}
	type uRow struct {
		id         int
		email      string
		lang       string
		notifySent string
	}
	var users []uRow
	for rows.Next() {
		var u uRow
		var email, lang, notif sql.NullString
		if err := rows.Scan(&u.id, &email, &lang, &notif); err == nil {
			u.email = email.String
			u.lang = lang.String
			u.notifySent = notif.String
			users = append(users, u)
		}
	}
	_ = rows.Close()

	todayDate := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	for _, u := range users {
		objRows, err := s.db.QueryContext(ctx, `
			SELECT CAST(gs_objects.object_expire_dt AS CHAR)
			FROM gs_user_objects
			INNER JOIN gs_objects ON gs_user_objects.imei = gs_objects.imei
			WHERE gs_user_objects.user_id=? AND gs_objects.active='true' AND gs_objects.object_expire='true'`,
			u.id,
		)
		if err != nil {
			continue
		}
		notify := false
		for objRows.Next() {
			var expDt sql.NullString
			if err := objRows.Scan(&expDt); err == nil {
				if tExp, err := time.Parse("2006-01-02", strings.TrimSpace(expDt.String)); err == nil {
					if tExp.Sub(todayDate).Hours()/24.0 <= float64(s.cfg.NotifyObjExpirePeriod) {
						notify = true
						break
					}
				}
			}
		}
		_ = objRows.Close()

		if notify {
			if u.notifySent != "true" {
				tpl := s.notifier.GetDefaultTemplate(ctx, "expiring_objects", u.lang)
				replacer := strings.NewReplacer("%SERVER_NAME%", s.cfg.ServerName, "%URL_SHOP%", s.cfg.URLShop)
				if sent, err := s.notifier.SendEmail(u.email, replacer.Replace(tpl.Subject), replacer.Replace(tpl.Message), false, "", nil); err == nil && sent > 0 {
					_, _ = s.db.ExecContext(ctx, `UPDATE gs_users SET notify_object_expire='true' WHERE id=?`, u.id)
				}
			}
		} else {
			_, _ = s.db.ExecContext(ctx, `UPDATE gs_users SET notify_object_expire='false' WHERE id=?`, u.id)
		}
	}
}

// =========================================================================
// Service 12 Hours Jobs (Clear Various, Clear History, Server Cleanup)
// =========================================================================

func (s *ServiceHandler) serviceClearVarious(ctx context.Context) {
	if s.cfg.HistoryPeriod < 30 {
		return
	}

	cutoff1Day := s.cfg.DateSubStr(1)
	cutoff6Days := s.cfg.DateSubStr(6)
	cutoff30Days := s.cfg.DateSubStr(30)
	cutoff12Hours := s.cfg.TimeSubStr(12 * time.Hour)
	cutoffHistory := s.cfg.DateSubStr(s.cfg.HistoryPeriod)

	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_failed_logins WHERE dt_login < ?`, cutoff1Day)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_account_recover WHERE dt_recover < ?`, cutoff1Day)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_usage WHERE dt_usage < ?`, cutoff6Days)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_object_cmd_exec WHERE dt_cmd < ?`, cutoff1Day)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_push_queue WHERE dt_push < ?`, cutoff12Hours)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_email_queue WHERE dt_email < ?`, cutoff12Hours)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_sms_queue WHERE dt_sms < ?`, cutoff12Hours)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_webhook_queue WHERE dt_webhook < ?`, cutoff12Hours)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_sms_gateway_app WHERE dt_sms < ?`, cutoff1Day)

	// Delete old generated report files & rows
	if rows, err := s.db.QueryContext(ctx, `SELECT report_id, report_file FROM gs_user_reports_generated WHERE dt_report < ?`, cutoff30Days); err == nil {
		type repItem struct {
			id   int64
			file string
		}
		var list []repItem
		for rows.Next() {
			var it repItem
			var f sql.NullString
			if err := rows.Scan(&it.id, &f); err == nil {
				it.file = f.String
				list = append(list, it)
			}
		}
		_ = rows.Close()
		for _, it := range list {
			_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_reports_generated WHERE report_id=?`, it.id)
			if it.file != "" && s.cfg.PathRoot != "" {
				_ = os.Remove(filepath.Join(s.cfg.PathRoot, "data", "user", "reports", filepath.Base(it.file)))
			}
		}
	}

	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_last_events_data WHERE dt_tracker < ?`, cutoff6Days)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_events_data WHERE dt_tracker < ?`, cutoffHistory)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_object_tasks WHERE dt_task < ?`, cutoffHistory)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_rilogbook_data WHERE dt_tracker < ?`, cutoffHistory)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_dtc_data WHERE dt_tracker < ?`, cutoffHistory)

	// Delete old camera image files & rows
	if rows, err := s.db.QueryContext(ctx, `SELECT img_id, img_file FROM gs_object_img WHERE dt_tracker < ?`, cutoffHistory); err == nil {
		type imgItem struct {
			id   int64
			file string
		}
		var list []imgItem
		for rows.Next() {
			var it imgItem
			var f sql.NullString
			if err := rows.Scan(&it.id, &f); err == nil {
				it.file = f.String
				list = append(list, it)
			}
		}
		_ = rows.Close()
		for _, it := range list {
			_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_object_img WHERE img_id=?`, it.id)
			if it.file != "" && s.cfg.PathRoot != "" {
				_ = os.Remove(filepath.Join(s.cfg.PathRoot, "data", "img", filepath.Base(it.file)))
			}
		}
	}
}

func (s *ServiceHandler) serviceClearHistory(ctx context.Context) {
	if s.cfg.HistoryPeriod < 30 {
		return
	}

	batchSize := s.cfg.HistoryDeleteBatchSize
	if batchSize <= 0 {
		batchSize = 10000
	}

	cutoffHistory := s.cfg.DateSubStr(s.cfg.HistoryPeriod)

	if s.cfg.NewTableStructure {
		// Chunked delete to prevent long InnoDB table/gap locks
		q := fmt.Sprintf(`DELETE FROM gs_object_data WHERE dt_tracker < ? LIMIT %d`, batchSize)
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}
			res, err := s.db.ExecContext(ctx, q, cutoffHistory)
			if err != nil {
				log.Printf("[WARN] serviceClearHistory err: %v", err)
				return
			}
			affected, _ := res.RowsAffected()
			if affected < int64(batchSize) {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		return
	}

	rows, err := s.db.QueryContext(ctx, `SELECT imei FROM gs_objects ORDER BY imei ASC`)
	if err != nil {
		return
	}
	var imeis []string
	for rows.Next() {
		var imei string
		if err := rows.Scan(&imei); err == nil && IsAlnum(imei) {
			imeis = append(imeis, imei)
		}
	}
	_ = rows.Close()

	for _, imei := range imeis {
		q := fmt.Sprintf(`DELETE FROM gs_object_data_%s WHERE dt_tracker < ?`, imei)
		_, _ = s.db.ExecContext(ctx, q, cutoffHistory)
	}
}

func (s *ServiceHandler) serviceServerCleanup(ctx context.Context) {
	if s.cfg.ServerCleanupUsersAE && s.cfg.ServerCleanupUsersDays > 0 {
		s.serverCleanupUsers(ctx, s.cfg.ServerCleanupUsersDays)
	}
	if s.cfg.ServerCleanupObjectsNotActivatedAE && s.cfg.ServerCleanupObjectsNotActivatedDays > 0 {
		s.serverCleanupObjectsNotActivated(ctx, s.cfg.ServerCleanupObjectsNotActivatedDays)
	}
	if s.cfg.ServerCleanupObjectsNotUsedAE {
		s.serverCleanupObjectsNotUsed(ctx)
	}
	if s.cfg.ServerCleanupDbJunkAE {
		s.serverCleanupDbJunk(ctx)
	}
}

func (s *ServiceHandler) serverCleanupUsers(ctx context.Context, days int) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id FROM gs_users
		WHERE privileges NOT LIKE '%super_admin%'
		  AND privileges NOT LIKE '%admin%'
		  AND privileges NOT LIKE '%manager%'
		  AND privileges NOT LIKE '%subuser%'
		  AND dt_login < ?`, s.cfg.DateSubStr(days))
	if err != nil {
		return
	}
	var userIDs []int
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err == nil {
			userIDs = append(userIDs, id)
		}
	}
	_ = rows.Close()

	for _, uid := range userIDs {
		var activeObjs int
		_ = s.db.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM gs_user_objects uo
			INNER JOIN gs_objects o ON uo.imei = o.imei
			WHERE uo.user_id=? AND o.active='true'`, uid).Scan(&activeObjs)
		if activeObjs > 0 {
			continue
		}

		var billingObjs sql.NullInt64
		_ = s.db.QueryRowContext(ctx, `SELECT COALESCE(SUM(objects), 0) FROM gs_user_billing_plans WHERE user_id=?`, uid).Scan(&billingObjs)
		if billingObjs.Int64 > 0 {
			continue
		}

		s.delUser(ctx, uid)
	}
}

func (s *ServiceHandler) serverCleanupObjectsNotActivated(ctx context.Context, days int) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT imei FROM gs_objects
		WHERE active='false' AND object_expire='true' AND object_expire_dt < ?`, s.cfg.DateSubStr(days))
	if err != nil {
		return
	}
	var imeis []string
	for rows.Next() {
		var imei string
		if err := rows.Scan(&imei); err == nil {
			imeis = append(imeis, imei)
		}
	}
	_ = rows.Close()

	for _, imei := range imeis {
		s.delObjectSystem(ctx, imei)
	}
}

func (s *ServiceHandler) serverCleanupObjectsNotUsed(ctx context.Context) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT o.imei FROM gs_objects o
		LEFT JOIN gs_user_objects uo ON o.imei = uo.imei
		WHERE uo.imei IS NULL`)
	if err != nil {
		return
	}
	var imeis []string
	for rows.Next() {
		var imei string
		if err := rows.Scan(&imei); err == nil {
			imeis = append(imeis, imei)
		}
	}
	_ = rows.Close()

	for _, imei := range imeis {
		s.delObjectSystem(ctx, imei)
	}
}

func (s *ServiceHandler) serverCleanupDbJunk(ctx context.Context) {
	// Orphan subusers
	_, _ = s.db.ExecContext(ctx, `
		DELETE FROM gs_users
		WHERE privileges LIKE '%subuser%'
		  AND manager_id NOT IN (SELECT id FROM (SELECT id FROM gs_users WHERE privileges NOT LIKE '%subuser%') AS t)`)

	// Orphan user records
	userTables := []string{
		"gs_user_objects", "gs_user_object_groups", "gs_user_object_drivers",
		"gs_user_object_passengers", "gs_user_object_trailers", "gs_user_places_groups",
		"gs_user_markers", "gs_user_routes", "gs_user_zones", "gs_user_cmd",
		"gs_user_cmd_schedule", "gs_user_events", "gs_user_last_events_data",
		"gs_user_events_data", "gs_user_templates", "gs_user_reports", "gs_user_billing_plans",
	}
	for _, tbl := range userTables {
		_, _ = s.db.ExecContext(ctx, fmt.Sprintf(
			`DELETE FROM %s WHERE user_id NOT IN (SELECT id FROM gs_users WHERE privileges NOT LIKE '%%subuser%%')`, tbl))
	}

	// Orphan object records
	objTables := []string{"gs_user_objects", "gs_object_sensors", "gs_object_services", "gs_object_custom_fields"}
	for _, tbl := range objTables {
		_, _ = s.db.ExecContext(ctx, fmt.Sprintf(
			`DELETE FROM %s WHERE imei NOT IN (SELECT imei FROM gs_objects)`, tbl))
	}

	// Orphan event status records
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_events_status WHERE event_id NOT IN (SELECT event_id FROM gs_user_events)`)
}

func (s *ServiceHandler) delUser(ctx context.Context, userID int) {
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_users WHERE id=?`, userID)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_users WHERE privileges LIKE '%subuser%' AND manager_id=?`, userID)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_billing_plans WHERE user_id=?`, userID)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_zones WHERE user_id=?`, userID)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_markers WHERE user_id=?`, userID)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_objects WHERE user_id=?`, userID)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_object_groups WHERE user_id=?`, userID)

	if rows, err := s.db.QueryContext(ctx, `SELECT driver_img_file FROM gs_user_object_drivers WHERE user_id=?`, userID); err == nil {
		var files []string
		for rows.Next() {
			var f sql.NullString
			if err := rows.Scan(&f); err == nil && f.String != "" {
				files = append(files, f.String)
			}
		}
		_ = rows.Close()
		for _, f := range files {
			if s.cfg.PathRoot != "" {
				_ = os.Remove(filepath.Join(s.cfg.PathRoot, "data", "user", "drivers", filepath.Base(f)))
			}
		}
	}

	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_object_drivers WHERE user_id=?`, userID)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_object_passengers WHERE user_id=?`, userID)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_object_trailers WHERE user_id=?`, userID)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_object_cmd_exec WHERE user_id=?`, userID)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_cmd WHERE user_id=?`, userID)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_cmd_schedule WHERE user_id=?`, userID)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_reports WHERE user_id=?`, userID)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_events_status WHERE event_id IN (SELECT event_id FROM gs_user_events WHERE user_id=?)`, userID)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_events WHERE user_id=?`, userID)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_last_events_data WHERE user_id=?`, userID)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_events_data WHERE user_id=?`, userID)
}

func (s *ServiceHandler) delObjectSystem(ctx context.Context, imei string) {
	imei = strings.ToUpper(strings.TrimSpace(imei))
	if !IsAlnum(imei) {
		return
	}
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_objects WHERE imei=?`, imei)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_rilogbook_data WHERE imei=?`, imei)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_dtc_data WHERE imei=?`, imei)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_object_sensors WHERE imei=?`, imei)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_object_services WHERE imei=?`, imei)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_object_custom_fields WHERE imei=?`, imei)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_objects WHERE imei=?`, imei)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_last_events_data WHERE imei=?`, imei)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_events_data WHERE imei=?`, imei)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_user_events_status WHERE imei=?`, imei)

	if rows, err := s.db.QueryContext(ctx, `SELECT img_file FROM gs_object_img WHERE imei=?`, imei); err == nil {
		var files []string
		for rows.Next() {
			var f sql.NullString
			if err := rows.Scan(&f); err == nil && f.String != "" {
				files = append(files, f.String)
			}
		}
		_ = rows.Close()
		for _, f := range files {
			if s.cfg.PathRoot != "" {
				_ = os.Remove(filepath.Join(s.cfg.PathRoot, "data", "img", filepath.Base(f)))
			}
		}
	}

	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_object_img WHERE imei=?`, imei)
	_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_object_chat WHERE imei=?`, imei)

	if s.cfg.NewTableStructure {
		_, _ = s.db.ExecContext(ctx, `DELETE FROM gs_object_data WHERE imei=?`, imei)
	} else {
		_, _ = s.db.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS gs_object_data_%s", imei))
	}
}
