package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
)

type ProcessorStats struct {
	InsertedLoc         uint64
	InsertedNoLoc       uint64
	InsertedImgLoc      uint64
	SkippedEmptyIMEI    uint64
	SkippedInvalidIMEI  uint64
	SkippedInvalidSpeed uint64
	SkippedUnusedIMEI   uint64
	SkippedTimeInvalid  uint64
	SkippedLocFilter    uint64
	SkippedZeroCoord    uint64
	SkippedUnknownOp    uint64
	DBErrors            uint64
}

type Processor struct {
	db          *sql.DB
	cfg         Config
	httpClient  *http.Client
	eventEngine *EventEngine
	eventSem    chan struct{}
	traceAll    bool
	traceSet    map[string]struct{}
	traceLogger *log.Logger
	traceFile   *os.File
	stats       ProcessorStats
}

func (p *Processor) SetEventEngine(ee *EventEngine) {
	p.eventEngine = ee
}

func NewProcessor(db *sql.DB, cfg Config) *Processor {
	timeout := time.Duration(cfg.ForwardEventsTimeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = 5 * time.Second
	}

	evCap := cfg.WorkerConcurrency * 2
	if evCap <= 0 {
		evCap = 32
	}

	p := &Processor{
		db:  db,
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: timeout,
		},
		eventSem:    make(chan struct{}, evCap),
		traceSet:    make(map[string]struct{}),
		traceLogger: log.Default(),
	}

	rawTrace := strings.TrimSpace(cfg.TraceIMEIs)
	if rawTrace == "*" {
		p.traceAll = true
	} else if rawTrace != "" {
		for _, part := range strings.Split(rawTrace, ",") {
			imei := strings.ToUpper(strings.TrimSpace(part))
			if imei == "*" {
				p.traceAll = true
				break
			}
			if imei != "" {
				p.traceSet[imei] = struct{}{}
			}
		}
	}

	if cfg.TraceLogFile != "" && (p.traceAll || len(p.traceSet) > 0) {
		if dir := filepath.Dir(cfg.TraceLogFile); dir != "" && dir != "." {
			_ = os.MkdirAll(dir, 0755)
		}
		f, err := os.OpenFile(cfg.TraceLogFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
		if err != nil {
			log.Printf("[WARN] Failed to open TRACE_LOG_FILE=%s (falling back to stdout): %v", cfg.TraceLogFile, err)
		} else {
			p.traceFile = f
			p.traceLogger = log.New(f, "", log.LstdFlags|log.Lmicroseconds)
		}
	}

	return p
}

func (p *Processor) Close() {
	if p.traceFile != nil {
		_ = p.traceFile.Close()
		p.traceFile = nil
	}
}

func (p *Processor) shouldTrace(imei string) bool {
	if p.traceAll {
		return true
	}
	if len(p.traceSet) == 0 {
		return false
	}
	_, ok := p.traceSet[strings.ToUpper(strings.TrimSpace(imei))]
	return ok
}

func (p *Processor) tracef(imei, stage, format string, args ...interface{}) {
	if !p.shouldTrace(imei) {
		return
	}
	msg := fmt.Sprintf(format, args...)
	p.traceLogger.Printf("[TRACE] IMEI=%s stage=%s %s", strings.ToUpper(strings.TrimSpace(imei)), stage, msg)
}

func (p *Processor) StatsSnapshot() map[string]uint64 {
	return map[string]uint64{
		"inserted_loc":          atomic.LoadUint64(&p.stats.InsertedLoc),
		"inserted_noloc":        atomic.LoadUint64(&p.stats.InsertedNoLoc),
		"inserted_imgloc":       atomic.LoadUint64(&p.stats.InsertedImgLoc),
		"skipped_empty_imei":    atomic.LoadUint64(&p.stats.SkippedEmptyIMEI),
		"skipped_invalid_imei":  atomic.LoadUint64(&p.stats.SkippedInvalidIMEI),
		"skipped_invalid_speed": atomic.LoadUint64(&p.stats.SkippedInvalidSpeed),
		"skipped_unused_imei":   atomic.LoadUint64(&p.stats.SkippedUnusedIMEI),
		"skipped_time_invalid":  atomic.LoadUint64(&p.stats.SkippedTimeInvalid),
		"skipped_loc_filter":    atomic.LoadUint64(&p.stats.SkippedLocFilter),
		"skipped_zero_coord":    atomic.LoadUint64(&p.stats.SkippedZeroCoord),
		"skipped_unknown_op":    atomic.LoadUint64(&p.stats.SkippedUnknownOp),
		"db_errors":             atomic.LoadUint64(&p.stats.DBErrors),
	}
}

// ProcessBatch processes an array of RawLocPayload items just like listener.php / listener_mod.php
func (p *Processor) ProcessBatch(ctx context.Context, items []RawLocPayload) {
	now := time.Now().UTC()
	dtServer := now.In(p.cfg.Loc()).Format(TimeFormat)

	for _, raw := range items {
		if strings.TrimSpace(raw.IMEI) == "" {
			atomic.AddUint64(&p.stats.SkippedEmptyIMEI, 1)
			if p.traceAll {
				p.traceLogger.Printf("[TRACE] IMEI=<empty> stage=skip_empty_imei op=%q dt_tracker=%q ip=%s", raw.Op, raw.DtTracker, raw.IP)
			}
			continue
		}

		dtTracker := raw.DtTracker
		if p.cfg.Enable1024WeekRollover && dtTracker != "" {
			dtTracker = Apply1024WeekRollover(dtTracker, now)
		}

		loc := LocData{
			Op:          raw.Op,
			IMEI:        raw.IMEI,
			NetProtocol: raw.NetProtocol,
			Protocol:    raw.Protocol,
			IP:          raw.IP,
			Port:        string(raw.Port),
			DtServer:    dtServer,
			DtTracker:   dtTracker,
			Lat:         float64(raw.Lat),
			Lng:         float64(raw.Lng),
			Altitude:    float64(raw.Altitude),
			Angle:       float64(raw.Angle),
			Speed:       float64(raw.Speed),
			LocValid:    int(raw.LocValid),
			Params:      ParamsToArray(raw.Params),
			Event:       raw.Event,
			Img:         raw.Img,
		}

		p.tracef(loc.IMEI, "received", "op=%q raw_dt=%q rollover_dt=%q lat=%.6f lng=%.6f speed=%.0f loc_valid=%d proto=%s ip=%s:%s",
			loc.Op, raw.DtTracker, dtTracker, loc.Lat, loc.Lng, loc.Speed, loc.LocValid, loc.Protocol, loc.IP, loc.Port)

		switch loc.Op {
		case "loc":
			if err := p.InsertDBLoc(ctx, loc, now); err != nil {
				atomic.AddUint64(&p.stats.DBErrors, 1)
				log.Printf("[ERROR] InsertDBLoc IMEI=%s: %v", loc.IMEI, err)
				p.tracef(loc.IMEI, "db_error", "op=loc err=%v", err)
			}
		case "noloc":
			if err := p.InsertDBNoLoc(ctx, loc, now); err != nil {
				atomic.AddUint64(&p.stats.DBErrors, 1)
				log.Printf("[ERROR] InsertDBNoLoc IMEI=%s: %v", loc.IMEI, err)
				p.tracef(loc.IMEI, "db_error", "op=noloc err=%v", err)
			}
		case "imgloc":
			if err := p.InsertDBImgLoc(ctx, loc); err != nil {
				atomic.AddUint64(&p.stats.DBErrors, 1)
				log.Printf("[ERROR] InsertDBImgLoc IMEI=%s: %v", loc.IMEI, err)
				p.tracef(loc.IMEI, "db_error", "op=imgloc err=%v", err)
			}
		default:
			atomic.AddUint64(&p.stats.SkippedUnknownOp, 1)
			p.tracef(loc.IMEI, "skip_unknown_op", "op=%q", loc.Op)
		}
	}
}

// InsertDBLoc replicates insert_db_loc($loc) in server/s_insert.php
func (p *Processor) InsertDBLoc(ctx context.Context, loc LocData, now time.Time) error {
	// 1. Format data
	loc.IMEI = strings.ToUpper(strings.TrimSpace(loc.IMEI))
	loc.Lat = FormatCoord(loc.Lat)
	loc.Lng = FormatCoord(loc.Lng)
	loc.Altitude = math.Floor(loc.Altitude)
	loc.Angle = math.Floor(loc.Angle)
	loc.Speed = math.Floor(loc.Speed)
	loc.Protocol = strings.ToLower(loc.Protocol)
	loc.NetProtocol = strings.ToLower(loc.NetProtocol)

	// 2. Check for wrong IMEI & wrong speed
	if !IsAlnum(loc.IMEI) {
		atomic.AddUint64(&p.stats.SkippedInvalidIMEI, 1)
		p.tracef(loc.IMEI, "skip_invalid_imei", "non-alphanumeric IMEI")
		return nil
	}
	if loc.Speed > 1000 {
		atomic.AddUint64(&p.stats.SkippedInvalidSpeed, 1)
		p.tracef(loc.IMEI, "skip_invalid_speed", "speed=%.0f > 1000", loc.Speed)
		return nil
	}

	// 3. Get previous known location (also checks if object exists in gs_objects)
	locPrev, exists, err := p.GetGsObjectsData(ctx, loc.IMEI)
	if err != nil {
		return err
	}
	if !exists {
		atomic.AddUint64(&p.stats.SkippedUnusedIMEI, 1)
		p.tracef(loc.IMEI, "skip_unused_imei", "not found in gs_objects, inserting to gs_objects_unused")
		return p.InsertDBUnused(ctx, loc)
	}

	// 4. Apply GPS Rollover & future timestamp checks
	rawDtBeforeFix := loc.DtTracker
	var skip bool
	loc.DtTracker, skip = ApplySInsertTimeFixes(loc.DtTracker, now)
	if skip {
		atomic.AddUint64(&p.stats.SkippedTimeInvalid, 1)
		p.tracef(loc.IMEI, "skip_time_invalid", "dt_tracker=%q now_utc=%q (>24h future or unparseable)", rawDtBeforeFix, now.UTC().Format(TimeFormat))
		return nil
	}

	// 5. Adjust GPS time using object's time_adj setting, then convert UTC -> configured TIMEZONE
	loc.DtTracker = AdjustObjectTime(loc.DtTracker, locPrev.TimeAdj)
	loc.DtTracker = ConvertUTCToLocation(loc.DtTracker, p.cfg.Loc())

	// 6. Merge params only if dt_tracker is newer or equal
	isNewerOrEqual := CompareTrackerTimeInLocation(loc.DtTracker, locPrev.DtTracker, p.cfg.Loc()) >= 0
	var sensors []ObjectSensor

	if isNewerOrEqual {
		loc.Params = MergeParams(locPrev.Params, loc.Params)

		// Check if there are any sensor values to ignore due to ignition off
		sensors, _ = p.GetObjectSensors(ctx, loc.IMEI)
		var accSensor *ObjectSensor
		var ignoreSensors []ObjectSensor

		for i := range sensors {
			if sensors[i].Type == "acc" && accSensor == nil {
				accSensor = &sensors[i]
			}
			if sensors[i].AccIgnore == "true" {
				ignoreSensors = append(ignoreSensors, sensors[i])
			}
		}

		if accSensor != nil && len(ignoreSensors) > 0 {
			accData := GetSensorValue(loc.Params, *accSensor)
			if accData.ValueNum == 0 {
				for _, ig := range ignoreSensors {
					if prevVal, ok := locPrev.Params[ig.Param]; ok {
						loc.Params[ig.Param] = prevVal
					} else {
						delete(loc.Params, ig.Param)
					}
				}
			}
		}
	} else {
		sensors, _ = p.GetObjectSensors(ctx, loc.IMEI)
	}

	// 7. Update gs_objects, status, odometer/engine_hours, logbook (ri), and DTC
	if err := p.InsertDBObjects(ctx, &loc, locPrev, isNewerOrEqual); err != nil {
		return err
	}
	if err := p.InsertDBStatus(ctx, loc, locPrev, isNewerOrEqual, sensors); err != nil {
		return err
	}
	if err := p.InsertDBOdoEngh(ctx, loc, locPrev, isNewerOrEqual, sensors); err != nil {
		return err
	}
	if err := p.InsertDBRI(ctx, loc, locPrev, isNewerOrEqual, sensors); err != nil {
		return err
	}
	if err := p.InsertDBDTC(ctx, loc); err != nil {
		return err
	}

	// 8. Check for duplicate locations (loc_filter) and insert into gs_object_data
	if !LocFilter(loc, locPrev, p.cfg.LocationFilter) {
		if loc.Lat == 0 || loc.Lng == 0 {
			atomic.AddUint64(&p.stats.SkippedZeroCoord, 1)
			p.tracef(loc.IMEI, "skip_zero_coord", "gs_objects updated, skipped gs_object_data because lat=%.6f lng=%.6f", loc.Lat, loc.Lng)
		} else {
			if err := p.InsertDBObjectData(ctx, loc); err != nil {
				return err
			}
			atomic.AddUint64(&p.stats.InsertedLoc, 1)
			p.tracef(loc.IMEI, "inserted_loc", "dt_tracker=%q dt_server=%q lat=%.6f lng=%.6f speed=%.0f newer=%v",
				loc.DtTracker, loc.DtServer, loc.Lat, loc.Lng, loc.Speed, isNewerOrEqual)
		}

		if loc.LocValid == 0 && (loc.Lat == 0 || loc.Lng == 0) {
			loc.DtTracker = locPrev.DtTracker
			loc.Lat = locPrev.Lat
			loc.Lng = locPrev.Lng
			loc.Altitude = locPrev.Altitude
			loc.Angle = locPrev.Angle
			loc.Speed = locPrev.Speed
		}

		// 9. Trigger check_events if coordinates are non-zero
		if loc.Lat != 0 && loc.Lng != 0 {
			if CompareTrackerTimeInLocation(loc.DtTracker, locPrev.DtTracker, p.cfg.Loc()) >= 0 {
				p.ForwardCheckEvents(loc, &locPrev, true, true, false)
			} else {
				p.ForwardCheckEvents(loc, nil, false, false, false)
			}
		}
	} else {
		atomic.AddUint64(&p.stats.SkippedLocFilter, 1)
		p.tracef(loc.IMEI, "skip_loc_filter", "gs_objects updated, skipped gs_object_data (duplicate/drift) lat=%.6f lng=%.6f prev_lat=%.6f prev_lng=%.6f prev_dt_server=%q",
			loc.Lat, loc.Lng, locPrev.Lat, locPrev.Lng, locPrev.DtServer)
	}

	return nil
}

// InsertDBNoLoc replicates insert_db_noloc($loc) in server/s_insert.php
func (p *Processor) InsertDBNoLoc(ctx context.Context, loc LocData, now time.Time) error {
	loc.IMEI = strings.ToUpper(strings.TrimSpace(loc.IMEI))
	loc.Protocol = strings.ToLower(loc.Protocol)
	loc.NetProtocol = strings.ToLower(loc.NetProtocol)

	if !IsAlnum(loc.IMEI) {
		atomic.AddUint64(&p.stats.SkippedInvalidIMEI, 1)
		p.tracef(loc.IMEI, "skip_invalid_imei", "op=noloc non-alphanumeric IMEI")
		return nil
	}

	locPrev, exists, err := p.GetGsObjectsData(ctx, loc.IMEI)
	if err != nil {
		return err
	}
	if !exists {
		atomic.AddUint64(&p.stats.SkippedUnusedIMEI, 1)
		p.tracef(loc.IMEI, "skip_unused_imei", "op=noloc not found in gs_objects")
		return nil
	}

	loc.DtTracker = locPrev.DtTracker
	loc.Lat = locPrev.Lat
	loc.Lng = locPrev.Lng
	loc.Altitude = locPrev.Altitude
	loc.Angle = locPrev.Angle
	loc.Speed = locPrev.Speed

	if loc.Speed > 0 {
		if tTracker, ok := ParseTimeInLocation(loc.DtTracker, p.cfg.Loc()); ok {
			if now.Unix()-tTracker.Unix() >= 150 {
				loc.Speed = 0
			}
		}
	}

	loc.LocValid = locPrev.LocValid
	loc.Params = MergeParams(locPrev.Params, loc.Params)
	paramsJSON, _ := json.Marshal(loc.Params)

	q := `UPDATE gs_objects SET protocol=?, net_protocol=?, ip=?, port=?, dt_server=?, speed=?, params=? WHERE imei=?`
	if _, err := p.db.ExecContext(ctx, q,
		loc.Protocol, loc.NetProtocol, loc.IP, loc.Port, loc.DtServer, loc.Speed, string(paramsJSON), loc.IMEI,
	); err != nil {
		return err
	}
	atomic.AddUint64(&p.stats.InsertedNoLoc, 1)
	p.tracef(loc.IMEI, "updated_noloc", "dt_server=%q speed=%.0f", loc.DtServer, loc.Speed)

	if loc.Lat != 0 && loc.Lng != 0 {
		sensors, _ := p.GetObjectSensors(ctx, loc.IMEI)
		_ = p.InsertDBStatus(ctx, loc, locPrev, true, sensors)
		_ = p.InsertDBOdoEngh(ctx, loc, locPrev, true, sensors)
		_ = p.InsertDBRI(ctx, loc, locPrev, true, sensors)
		_ = p.InsertDBDTC(ctx, loc)
		p.ForwardCheckEvents(loc, &locPrev, false, true, false)
	}

	return nil
}

// InsertDBImgLoc replicates insert_db_imgloc($loc) in server/s_insert.php
func (p *Processor) InsertDBImgLoc(ctx context.Context, loc LocData) error {
	loc.IMEI = strings.ToUpper(strings.TrimSpace(loc.IMEI))
	loc.Lat = FormatCoord(loc.Lat)
	loc.Lng = FormatCoord(loc.Lng)
	loc.Altitude = math.Floor(loc.Altitude)
	loc.Angle = math.Floor(loc.Angle)
	loc.Speed = math.Floor(loc.Speed)
	loc.Protocol = strings.ToLower(loc.Protocol)
	loc.NetProtocol = strings.ToLower(loc.NetProtocol)

	if !IsAlnum(loc.IMEI) {
		atomic.AddUint64(&p.stats.SkippedInvalidIMEI, 1)
		p.tracef(loc.IMEI, "skip_invalid_imei", "op=imgloc non-alphanumeric IMEI")
		return nil
	}

	locPrev, exists, err := p.GetGsObjectsData(ctx, loc.IMEI)
	if err != nil {
		return err
	}
	if !exists {
		atomic.AddUint64(&p.stats.SkippedUnusedIMEI, 1)
		p.tracef(loc.IMEI, "skip_unused_imei", "op=imgloc not found in gs_objects")
		return nil
	}

	if loc.Lat == 0 || loc.Lng == 0 {
		loc.Lat = locPrev.Lat
		loc.Lng = locPrev.Lng
		loc.Altitude = locPrev.Altitude
		loc.Angle = locPrev.Angle
		loc.Speed = locPrev.Speed
	}

	loc.DtTracker = ConvertUTCToLocation(loc.DtTracker, p.cfg.Loc())

	imgFile := fmt.Sprintf("%s_%s.jpg", loc.IMEI, loc.DtServer)
	imgFile = strings.ReplaceAll(imgFile, "-", "")
	imgFile = strings.ReplaceAll(imgFile, ":", "")
	imgFile = strings.ReplaceAll(imgFile, " ", "_")
	imgFile = filepath.Base(imgFile)

	paramsJSON, _ := json.Marshal(loc.Params)
	q := `INSERT INTO gs_object_img (img_file, imei, dt_server, dt_tracker, lat, lng, altitude, angle, speed, params)
	      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	_, _ = p.db.ExecContext(ctx, q,
		imgFile, loc.IMEI, loc.DtServer, loc.DtTracker,
		loc.Lat, loc.Lng, loc.Altitude, loc.Angle, loc.Speed, string(paramsJSON),
	)

	postData, err := hex.DecodeString(loc.Img)
	if err == nil && len(postData) >= 3 && postData[0] == 0xFF && postData[1] == 0xD8 && postData[2] == 0xFF {
		imgDir := filepath.Join(p.cfg.PathRoot, "data", "img")
		_ = os.MkdirAll(imgDir, 0755)
		imgPath := filepath.Join(imgDir, imgFile)
		_ = os.WriteFile(imgPath, postData, 0644)
	}
	atomic.AddUint64(&p.stats.InsertedImgLoc, 1)
	p.tracef(loc.IMEI, "inserted_imgloc", "img_file=%s dt_tracker=%q", imgFile, loc.DtTracker)
	return nil
}

// InsertDBUnused replicates insert_db_unused($loc)
func (p *Processor) InsertDBUnused(ctx context.Context, loc LocData) error {
	q := `INSERT INTO gs_objects_unused (imei, protocol, net_protocol, ip, port, dt_server, count)
	      VALUES (?, ?, ?, ?, ?, ?, 1)
	      ON DUPLICATE KEY UPDATE protocol=VALUES(protocol), net_protocol=VALUES(net_protocol),
	      ip=VALUES(ip), port=VALUES(port), dt_server=VALUES(dt_server), count=count+1`
	_, err := p.db.ExecContext(ctx, q, loc.IMEI, loc.Protocol, loc.NetProtocol, loc.IP, loc.Port, loc.DtServer)
	return err
}

// InsertDBObjects replicates insert_db_objects($loc, $loc_prev)
func (p *Processor) InsertDBObjects(ctx context.Context, loc *LocData, locPrev ObjectRow, isNewerOrEqual bool) error {
	paramsJSON, _ := json.Marshal(loc.Params)

	if isNewerOrEqual {
		if loc.LocValid == 1 {
			if loc.Angle == 0 {
				loc.Angle = GetAngle(locPrev.Lat, locPrev.Lng, loc.Lat, loc.Lng)
			}
			q := `UPDATE gs_objects SET protocol=?, net_protocol=?, ip=?, port=?, dt_server=?, dt_tracker=?,
			      lat=?, lng=?, altitude=?, angle=?, speed=?, loc_valid='1', params=? WHERE imei=?`
			_, err := p.db.ExecContext(ctx, q,
				loc.Protocol, loc.NetProtocol, loc.IP, loc.Port, loc.DtServer, loc.DtTracker,
				loc.Lat, loc.Lng, loc.Altitude, loc.Angle, loc.Speed, string(paramsJSON), loc.IMEI,
			)
			return err
		}

		loc.Speed = 0
		q := `UPDATE gs_objects SET protocol=?, net_protocol=?, ip=?, port=?, dt_server=?,
		      speed=?, loc_valid='0', params=? WHERE imei=?`
		_, err := p.db.ExecContext(ctx, q,
			loc.Protocol, loc.NetProtocol, loc.IP, loc.Port, loc.DtServer,
			loc.Speed, string(paramsJSON), loc.IMEI,
		)
		return err
	}

	q := `UPDATE gs_objects SET protocol=?, net_protocol=?, ip=?, port=?, dt_server=? WHERE imei=?`
	_, err := p.db.ExecContext(ctx, q, loc.Protocol, loc.NetProtocol, loc.IP, loc.Port, loc.DtServer, loc.IMEI)
	return err
}

// InsertDBObjectData replicates insert_db_object_data($loc)
func (p *Processor) InsertDBObjectData(ctx context.Context, loc LocData) error {
	if loc.Lat == 0 || loc.Lng == 0 {
		return nil
	}
	paramsJSON, _ := json.Marshal(loc.Params)

	if p.cfg.NewTableStructure {
		q := `INSERT INTO gs_object_data (imei, dt_server, dt_tracker, lat, lng, altitude, angle, speed, params, created_at, updated_at)
		      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NOW(), NOW())`
		_, err := p.db.ExecContext(ctx, q,
			loc.IMEI, loc.DtServer, loc.DtTracker,
			loc.Lat, loc.Lng, loc.Altitude, loc.Angle, loc.Speed, string(paramsJSON),
		)
		return err
	}

	tableName := "gs_object_data_" + loc.IMEI
	q := fmt.Sprintf(`INSERT INTO %s (dt_server, dt_tracker, lat, lng, altitude, angle, speed, params)
	                  VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, tableName)
	_, err := p.db.ExecContext(ctx, q,
		loc.DtServer, loc.DtTracker,
		loc.Lat, loc.Lng, loc.Altitude, loc.Angle, loc.Speed, string(paramsJSON),
	)
	return err
}

// InsertDBStatus replicates insert_db_status($loc, $loc_prev)
func (p *Processor) InsertDBStatus(ctx context.Context, loc LocData, locPrev ObjectRow, isNewerOrEqual bool, sensors []ObjectSensor) error {
	if !isNewerOrEqual {
		return nil
	}

	tzLoc := p.cfg.Loc()
	dtLastStop := ParseUnixInLocation(locPrev.DtLastStop, tzLoc)
	dtLastIdle := ParseUnixInLocation(locPrev.DtLastIdle, tzLoc)
	dtLastMove := ParseUnixInLocation(locPrev.DtLastMove, tzLoc)
	dtServerSec := ParseUnixInLocation(loc.DtServer, tzLoc)

	if loc.LocValid == 1 {
		if (dtLastStop <= 0 || dtLastStop < dtLastMove) && loc.Speed == 0 {
			_, _ = p.db.ExecContext(ctx, `UPDATE gs_objects SET dt_last_stop=? WHERE imei=?`, loc.DtServer, loc.IMEI)
			dtLastStop = dtServerSec
		}
		if dtLastStop >= dtLastMove && loc.Speed > 0 {
			_, _ = p.db.ExecContext(ctx, `UPDATE gs_objects SET dt_last_move=? WHERE imei=?`, loc.DtServer, loc.IMEI)
			dtLastMove = dtServerSec
		}
	} else {
		if (dtLastStop <= 0 || dtLastStop < dtLastMove) && loc.Speed == 0 {
			_, _ = p.db.ExecContext(ctx, `UPDATE gs_objects SET dt_last_stop=? WHERE imei=?`, loc.DtServer, loc.IMEI)
			dtLastStop = dtServerSec
		}
	}

	// Status idle
	if dtLastStop >= dtLastMove {
		var accParam string
		for _, s := range sensors {
			if s.Type == "acc" {
				accParam = s.Param
				break
			}
		}
		if accParam != "" {
			if rawVal, ok := loc.Params[accParam]; ok {
				valStr := fmt.Sprintf("%v", rawVal)
				if valStr == "1" && dtLastIdle <= 0 {
					_, _ = p.db.ExecContext(ctx, `UPDATE gs_objects SET dt_last_idle=? WHERE imei=?`, loc.DtServer, loc.IMEI)
				} else if valStr == "0" && dtLastIdle > 0 {
					_, _ = p.db.ExecContext(ctx, `UPDATE gs_objects SET dt_last_idle='0000-00-00 00:00:00' WHERE imei=?`, loc.IMEI)
				}
			}
		}
	} else if dtLastIdle > 0 {
		_, _ = p.db.ExecContext(ctx, `UPDATE gs_objects SET dt_last_idle='0000-00-00 00:00:00' WHERE imei=?`, loc.IMEI)
	}

	return nil
}

// InsertDBOdoEngh replicates insert_db_odo_engh($loc, $loc_prev)
func (p *Processor) InsertDBOdoEngh(ctx context.Context, loc LocData, locPrev ObjectRow, isNewerOrEqual bool, sensors []ObjectSensor) error {
	// 1. Odometer GPS
	if locPrev.OdometerType == "gps" && isNewerOrEqual && loc.LocValid == 1 {
		if locPrev.Lat != 0 && locPrev.Lng != 0 && loc.Speed > 3 {
			odometer := GetLengthBetweenCoordinates(locPrev.Lat, locPrev.Lng, loc.Lat, loc.Lng)
			if odometer > 0 {
				_, _ = p.db.ExecContext(ctx, `UPDATE gs_objects SET odometer = odometer + ?, mileage_1 = mileage_1 + ? WHERE imei=?`,
					odometer, odometer, loc.IMEI)
			}
		}
	}

	// 2. Odometer Sensor
	if locPrev.OdometerType == "sen" {
		for _, s := range sensors {
			if s.Type == "odo" {
				odo := GetSensorValue(loc.Params, s)
				if s.ResultType == "abs" && isNewerOrEqual {
					_, _ = p.db.ExecContext(ctx, `UPDATE gs_objects SET odometer = ? WHERE imei=?`, odo.ValueNum, loc.IMEI)
					mileage1 := odo.ValueNum - locPrev.Odometer
					if mileage1 > 0 {
						_, _ = p.db.ExecContext(ctx, `UPDATE gs_objects SET mileage_1 = ? WHERE imei=?`, mileage1, loc.IMEI)
					}
				} else if s.ResultType == "rel" && odo.ValueNum > 0 {
					_, _ = p.db.ExecContext(ctx, `UPDATE gs_objects SET odometer = odometer + ?, mileage_1 = mileage_1 + ? WHERE imei=?`,
						odo.ValueNum, odo.ValueNum, loc.IMEI)
				}
				break
			}
		}
	}

	// 3. Engine Hours ACC
	if locPrev.EngineHoursType == "acc" && isNewerOrEqual {
		var accParam string
		for _, s := range sensors {
			if s.Type == "acc" {
				accParam = s.Param
				break
			}
		}
		if accParam != "" {
			prevAcc := fmt.Sprintf("%v", locPrev.Params[accParam])
			curAcc := fmt.Sprintf("%v", loc.Params[accParam])
			if prevAcc == "1" && curAcc == "1" {
				var tCur, tPrev int64
				tzLoc := p.cfg.Loc()
				if loc.LocValid == 1 {
					tCur = ParseUnixInLocation(loc.DtTracker, tzLoc)
					tPrev = ParseUnixInLocation(locPrev.DtTracker, tzLoc)
				} else {
					tCur = ParseUnixInLocation(loc.DtServer, tzLoc)
					tPrev = ParseUnixInLocation(locPrev.DtServer, tzLoc)
				}
				if tCur > 0 && tPrev > 0 {
					diff := tCur - tPrev
					if diff > 0 && diff <= 300 {
						_, _ = p.db.ExecContext(ctx, `UPDATE gs_objects SET engine_hours = engine_hours + ? WHERE imei=?`, diff, loc.IMEI)
					}
				}
			}
		}
	}

	// 4. Engine Hours Sensor
	if locPrev.EngineHoursType == "sen" {
		for _, s := range sensors {
			if s.Type == "engh" {
				engh := GetSensorValue(loc.Params, s)
				if s.ResultType == "abs" && isNewerOrEqual {
					_, _ = p.db.ExecContext(ctx, `UPDATE gs_objects SET engine_hours = ? WHERE imei=?`, int64(engh.ValueNum), loc.IMEI)
				} else if s.ResultType == "rel" {
					_, _ = p.db.ExecContext(ctx, `UPDATE gs_objects SET engine_hours = engine_hours + ? WHERE imei=?`, int64(engh.ValueNum), loc.IMEI)
				}
				break
			}
		}
	}

	return nil
}

// InsertDBRI replicates insert_db_ri($loc, $loc_prev) for driver/passenger/trailer logbook
func (p *Processor) InsertDBRI(ctx context.Context, loc LocData, locPrev ObjectRow, isNewerOrEqual bool, sensors []ObjectSensor) error {
	if !isNewerOrEqual {
		return nil
	}
	groups := []string{"da", "pa", "ta"}
	for _, group := range groups {
		for _, s := range sensors {
			if s.Type == group {
				curVal := GetSensorValue(loc.Params, s).Value
				prevVal := GetSensorValue(locPrev.Params, s).Value
				if curVal != prevVal {
					addr := p.GeocoderGetAddress(ctx, loc.Lat, loc.Lng)
					q := `INSERT INTO gs_rilogbook_data (dt_server, dt_tracker, imei, ` + "`group`" + `, assign_id, lat, lng, address)
					      VALUES (?, ?, ?, ?, ?, ?, ?, ?)`
					_, _ = p.db.ExecContext(ctx, q, loc.DtServer, loc.DtTracker, loc.IMEI, group, curVal, loc.Lat, loc.Lng, addr)
				}
				break
			}
		}
	}
	return nil
}

// InsertDBDTC replicates insert_db_dtc($loc) for OBD trouble codes
func (p *Processor) InsertDBDTC(ctx context.Context, loc LocData) error {
	if !strings.HasPrefix(loc.Event, "dtc") {
		return nil
	}
	rawCodes := strings.TrimPrefix(loc.Event, "dtc:")
	codes := strings.Split(rawCodes, ",")
	for _, code := range codes {
		code = strings.ToUpper(strings.TrimSpace(code))
		if code == "" {
			continue
		}
		var count int
		qCheck := `SELECT COUNT(*) FROM gs_dtc_data WHERE imei=? AND code=? AND dt_server > ?`
		if err := p.db.QueryRowContext(ctx, qCheck, loc.IMEI, code, p.cfg.DateSubStr(1)).Scan(&count); err == nil && count == 0 {
			addr := p.GeocoderGetAddress(ctx, loc.Lat, loc.Lng)
			qIns := `INSERT INTO gs_dtc_data (dt_server, dt_tracker, imei, code, lat, lng, address) VALUES (?, ?, ?, ?, ?, ?, ?)`
			_, _ = p.db.ExecContext(ctx, qIns, loc.DtServer, loc.DtTracker, loc.IMEI, code, loc.Lat, loc.Lng, addr)
		}
	}
	return nil
}

// GetGsObjectsData fetches the device record from gs_objects
func (p *Processor) GetGsObjectsData(ctx context.Context, imei string) (ObjectRow, bool, error) {
	var row ObjectRow
	var paramsStr sql.NullString
	var dtServer, dtTracker, dtLastStop, dtLastIdle, dtLastMove, timeAdj, odoType, enghType sql.NullString
	var protocol, netProtocol, ip, port sql.NullString
	var lat, lng, altitude, angle, speed, odometer sql.NullFloat64
	var locValid, engineHours sql.NullInt64

	q := `SELECT imei, protocol, net_protocol, ip, port,
	             CAST(dt_server AS CHAR), CAST(dt_tracker AS CHAR),
	             lat, lng, altitude, angle, speed, loc_valid, params, time_adj,
	             CAST(dt_last_stop AS CHAR), CAST(dt_last_idle AS CHAR), CAST(dt_last_move AS CHAR),
	             odometer_type, engine_hours_type, odometer, engine_hours
	      FROM gs_objects WHERE imei = ? LIMIT 1`

	err := p.db.QueryRowContext(ctx, q, imei).Scan(
		&row.IMEI, &protocol, &netProtocol, &ip, &port,
		&dtServer, &dtTracker,
		&lat, &lng, &altitude, &angle, &speed, &locValid, &paramsStr, &timeAdj,
		&dtLastStop, &dtLastIdle, &dtLastMove,
		&odoType, &enghType, &odometer, &engineHours,
	)
	if err == sql.ErrNoRows {
		return row, false, nil
	}
	if err != nil {
		return row, false, err
	}

	row.Protocol = protocol.String
	row.NetProtocol = netProtocol.String
	row.IP = ip.String
	row.Port = port.String
	row.DtServer = dtServer.String
	row.DtTracker = dtTracker.String
	row.Lat = lat.Float64
	row.Lng = lng.Float64
	row.Altitude = altitude.Float64
	row.Angle = angle.Float64
	row.Speed = speed.Float64
	row.LocValid = int(locValid.Int64)
	row.TimeAdj = timeAdj.String
	row.DtLastStop = dtLastStop.String
	row.DtLastIdle = dtLastIdle.String
	row.DtLastMove = dtLastMove.String
	row.OdometerType = odoType.String
	row.EngineHoursType = enghType.String
	row.Odometer = odometer.Float64
	row.EngineHours = engineHours.Int64
	row.Params = ParseParamsString(paramsStr.String)

	return row, true, nil
}

// GetObjectSensors fetches all sensors for an IMEI from gs_object_sensors
func (p *Processor) GetObjectSensors(ctx context.Context, imei string) ([]ObjectSensor, error) {
	q := `SELECT sensor_id, imei, name, type, param, data_list, popup, result_type,
	             text_1, text_0, units, lv, hv, acc_ignore, formula, calibration, dictionary
	      FROM gs_object_sensors WHERE imei = ? ORDER BY name ASC`
	rows, err := p.db.QueryContext(ctx, q, imei)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []ObjectSensor
	for rows.Next() {
		var s ObjectSensor
		var accIgnore, formula, cal, dict sql.NullString
		var lv, hv sql.NullFloat64
		if err := rows.Scan(
			&s.SensorID, &s.IMEI, &s.Name, &s.Type, &s.Param, &s.DataList, &s.Popup, &s.ResultType,
			&s.Text1, &s.Text0, &s.Units, &lv, &hv, &accIgnore, &formula, &cal, &dict,
		); err == nil {
			s.Lv = lv.Float64
			s.Hv = hv.Float64
			s.AccIgnore = accIgnore.String
			s.Formula = formula.String
			s.Calibration = cal.String
			s.Dictionary = dict.String
			list = append(list, s)
		}
	}
	return list, nil
}

// GeocoderGetAddress replicates geocoderGetAddress($lat, $lng) using gs_geocoder_cache and tools/gc/<service>.php
func (p *Processor) GeocoderGetAddress(ctx context.Context, lat, lng float64) string {
	if lat == 0 || lng == 0 {
		return ""
	}
	if p.cfg.GeocoderCache {
		var cached string
		q := `SELECT address FROM gs_geocoder_cache WHERE (lat BETWEEN ? AND ?) AND (lng BETWEEN ? AND ?) LIMIT 1`
		if err := p.db.QueryRowContext(ctx, q, lat-0.000050, lat+0.000050, lng-0.000050, lng+0.000050).Scan(&cached); err == nil && cached != "" {
			return cached
		}
	}

	if p.cfg.URLRoot == "" || p.cfg.GeocoderService == "" {
		return ""
	}

	url := fmt.Sprintf("%s/tools/gc/%s.php?cmd=latlng&lat=%f&lng=%f", p.cfg.URLRoot, p.cfg.GeocoderService, lat, lng)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return ""
	}
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return ""
	}
	var address string
	if err := json.Unmarshal(body, &address); err == nil && address != "" {
		if p.cfg.GeocoderCache {
			_, _ = p.db.ExecContext(ctx, `INSERT INTO gs_geocoder_cache (lat, lng, address) VALUES (?, ?, ?)`, lat, lng, address)
		}
	}
	return address
}

// ForwardCheckEvents evaluates events natively in Go (when USE_NATIVE_EVENTS=true) or forwards to PHP bridge
func (p *Processor) ForwardCheckEvents(loc LocData, locPrev *ObjectRow, locEvents, paramsEvents, serviceEvents bool) {
	if p.cfg.UseNativeEvents && p.eventEngine != nil {
		var prevCopy *ObjectRow
		if locPrev != nil {
			cp := *locPrev
			prevCopy = &cp
		}
		el := EventLocFromLocData(loc, prevCopy)
		select {
		case p.eventSem <- struct{}{}:
			go func() {
				defer func() { <-p.eventSem }()
				evCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				p.eventEngine.CheckEvents(evCtx, el, prevCopy, locEvents, paramsEvents, serviceEvents)
			}()
		default:
			log.Printf("[WARN] Native event worker pool full, skipping event check for IMEI=%s", loc.IMEI)
		}
		return
	}

	if p.cfg.ForwardEventsURL == "" {
		return
	}
	payload := EventsBridgePayload{
		Loc:           loc,
		LocPrev:       locPrev,
		LocEvents:     locEvents,
		ParamsEvents:  paramsEvents,
		ServiceEvents: serviceEvents,
	}
	go func(pl EventsBridgePayload) {
		b, err := json.Marshal(pl)
		if err != nil {
			return
		}
		req, err := http.NewRequest(http.MethodPost, p.cfg.ForwardEventsURL, bytes.NewReader(b))
		if err != nil {
			return
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := p.httpClient.Do(req)
		if err != nil {
			log.Printf("[WARN] ForwardCheckEvents IMEI=%s err: %v", pl.Loc.IMEI, err)
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}(payload)
}

func CompareTrackerTime(dt1, dt2 string) int {
	return CompareTrackerTimeInLocation(dt1, dt2, time.UTC)
}

func CompareTrackerTimeInLocation(dt1, dt2 string, loc *time.Location) int {
	t1, ok1 := ParseTimeInLocation(dt1, loc)
	t2, ok2 := ParseTimeInLocation(dt2, loc)
	if !ok1 && !ok2 {
		return 0
	}
	if ok1 && !ok2 {
		return 1
	}
	if !ok1 && ok2 {
		return -1
	}
	if t1.After(t2) {
		return 1
	}
	if t1.Before(t2) {
		return -1
	}
	return 0
}

func ParseUnixOrZero(dt string) int64 {
	return ParseUnixInLocation(dt, time.UTC)
}

func ParseUnixInLocation(dt string, loc *time.Location) int64 {
	if t, ok := ParseTimeInLocation(dt, loc); ok {
		return t.Unix()
	}
	return 0
}
