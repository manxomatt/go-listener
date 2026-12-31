package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

type EventStats struct {
	ChecksRun       uint64
	EventsTriggered uint64
	EventErrors     uint64
}

type EventUserRow struct {
	ID                   int
	Username             string
	Email                string
	Language             string
	Units                string
	Timezone             string
	DST                  string
	DSTStart             string
	DSTEnd               string
	PushNotifyIdentifier string
	SMSGateway           string
	SMSGatewayType       string
	SMSGatewayURL        string
	SMSGatewayIdentifier string
	SMSGatewayServer     string
}

type EventObjectRow struct {
	IMEI        string
	UserID      int
	Active      string
	Name        string
	Model       string
	VIN         string
	PlateNumber string
	SimNumber   string
	DriverID    int
	TrailerID   int
	Odometer    float64
	EngineHours int64
	DtLastStop  string
	DtLastIdle  string
	DtLastMove  string
}

type UserEventRow struct {
	EventID                      int
	UserID                       int
	Type                         string
	Name                         string
	Active                       string
	DurationFromLastEvent        string
	DurationFromLastEventMinutes int
	WeekDays                     string
	DayTime                      string
	IMEI                         string
	CheckedValue                 string
	RouteTrigger                 string
	ZoneTrigger                  string
	Routes                       string
	Zones                        string
	NotifySystem                 string
	NotifyPush                   string
	NotifyEmail                  string
	NotifyEmailAddress           string
	NotifySMS                    string
	NotifySMSNumber              string
	EmailTemplateID              int
	SMSTemplateID                int
	NotifyArrow                  string
	NotifyArrowColor             string
	NotifyOHC                    string
	NotifyOHCColor               string
	WebhookSend                  string
	WebhookURL                   string
	CMDSend                      string
	CMDGateway                   string
	CMDType                      string
	CMDString                    string

	// Runtime populated fields
	EventDesc string
	ZoneName  string
	RouteName string
}

type EventLoc struct {
	IMEI       string
	DtServer   string
	DtTracker  string
	Lat        float64
	Lng        float64
	Altitude   float64
	Angle      float64
	Speed      float64
	LocValid   int
	Params     map[string]interface{}
	Event      string
	DtLastStop string
	DtLastIdle string
	DtLastMove string
}

type EventEngine struct {
	db        *sql.DB
	cfg       Config
	processor *Processor
	notifier  *Notifier
	stats     EventStats
}

func NewEventEngine(db *sql.DB, cfg Config, processor *Processor, notifier *Notifier) *EventEngine {
	return &EventEngine{
		db:        db,
		cfg:       cfg,
		processor: processor,
		notifier:  notifier,
	}
}

func (e *EventEngine) StatsSnapshot() map[string]uint64 {
	return map[string]uint64{
		"checks_run":       atomic.LoadUint64(&e.stats.ChecksRun),
		"events_triggered": atomic.LoadUint64(&e.stats.EventsTriggered),
		"event_errors":     atomic.LoadUint64(&e.stats.EventErrors),
	}
}

func EventLocFromLocData(loc LocData, prev *ObjectRow) EventLoc {
	el := EventLoc{
		IMEI:      strings.ToUpper(strings.TrimSpace(loc.IMEI)),
		DtServer:  loc.DtServer,
		DtTracker: loc.DtTracker,
		Lat:       loc.Lat,
		Lng:       loc.Lng,
		Altitude:  loc.Altitude,
		Angle:     loc.Angle,
		Speed:     loc.Speed,
		LocValid:  loc.LocValid,
		Params:    loc.Params,
		Event:     loc.Event,
	}
	if prev != nil {
		el.DtLastStop = prev.DtLastStop
		el.DtLastIdle = prev.DtLastIdle
		el.DtLastMove = prev.DtLastMove
	}
	return el
}

// CheckEvents replicates check_events($loc, $loc_prev, $loc_events, $params_events, $service_events) from server/s_events.php
func (e *EventEngine) CheckEvents(ctx context.Context, loc EventLoc, locPrev *ObjectRow, locEvents, paramsEvents, serviceEvents bool) {
	atomic.AddUint64(&e.stats.ChecksRun, 1)
	loc.IMEI = strings.ToUpper(strings.TrimSpace(loc.IMEI))
	if loc.IMEI == "" {
		return
	}

	q := `SELECT gs_objects.imei, gs_user_objects.user_id, gs_objects.active, gs_objects.name,
	             gs_objects.model, gs_objects.vin, gs_objects.plate_number, gs_objects.sim_number,
	             gs_user_objects.driver_id, gs_user_objects.trailer_id,
	             gs_objects.odometer, gs_objects.engine_hours,
	             CAST(gs_objects.dt_last_stop AS CHAR), CAST(gs_objects.dt_last_idle AS CHAR), CAST(gs_objects.dt_last_move AS CHAR)
	      FROM gs_objects
	      INNER JOIN gs_user_objects ON gs_objects.imei = gs_user_objects.imei
	      WHERE gs_user_objects.imei = ?`

	rows, err := e.db.QueryContext(ctx, q, loc.IMEI)
	if err != nil {
		atomic.AddUint64(&e.stats.EventErrors, 1)
		return
	}
	var objects []EventObjectRow
	for rows.Next() {
		var od EventObjectRow
		var active, name, model, vin, plate, sim, dtStop, dtIdle, dtMove sql.NullString
		var driverID, trailerID, engHours sql.NullInt64
		var odo sql.NullFloat64
		if err := rows.Scan(
			&od.IMEI, &od.UserID, &active, &name,
			&model, &vin, &plate, &sim,
			&driverID, &trailerID,
			&odo, &engHours,
			&dtStop, &dtIdle, &dtMove,
		); err == nil {
			od.Active = active.String
			od.Name = name.String
			od.Model = model.String
			od.VIN = vin.String
			od.PlateNumber = plate.String
			od.SimNumber = sim.String
			od.DriverID = int(driverID.Int64)
			od.TrailerID = int(trailerID.Int64)
			od.Odometer = odo.Float64
			od.EngineHours = engHours.Int64
			od.DtLastStop = dtStop.String
			od.DtLastIdle = dtIdle.String
			od.DtLastMove = dtMove.String
			objects = append(objects, od)
		}
	}
	_ = rows.Close()

	for _, od := range objects {
		if loc.DtLastStop == "" {
			loc.DtLastStop = od.DtLastStop
		}
		if loc.DtLastIdle == "" {
			loc.DtLastIdle = od.DtLastIdle
		}
		if loc.DtLastMove == "" {
			loc.DtLastMove = od.DtLastMove
		}

		ud, ok := e.getEventUser(ctx, od.UserID)
		if !ok {
			continue
		}

		events := e.getUserEventsForIMEI(ctx, od.UserID, loc.IMEI)
		for _, ed := range events {
			if ed.Active != "true" {
				continue
			}

			if locEvents {
				switch ed.Type {
				case "overspeed":
					e.eventOverspeed(ctx, ed, ud, od, loc)
				case "underspeed":
					e.eventUnderspeed(ctx, ed, ud, od, loc)
				case "route_in":
					e.eventRouteIn(ctx, ed, ud, od, loc)
				case "route_out":
					e.eventRouteOut(ctx, ed, ud, od, loc)
				case "zone_in":
					e.eventZoneIn(ctx, ed, ud, od, loc)
				case "zone_out":
					e.eventZoneOut(ctx, ed, ud, od, loc)
				}
			}

			if paramsEvents && locPrev != nil {
				switch ed.Type {
				case "param":
					e.eventParam(ctx, ed, ud, od, loc, *locPrev)
				case "sensor":
					e.eventSensor(ctx, ed, ud, od, loc, *locPrev)
				case "driverch":
					e.eventDriverChange(ctx, ed, ud, od, loc, *locPrev)
				case "trailerch":
					e.eventTrailerChange(ctx, ed, ud, od, loc, *locPrev)
				}
			}

			if serviceEvents {
				switch ed.Type {
				case "connyes", "connno":
					e.eventConnection(ctx, ed, ud, od, loc)
				case "gpsyes", "gpsno":
					e.eventGPS(ctx, ed, ud, od, loc)
				case "stopped", "moving", "engidle":
					e.eventStoppedMovingEngidle(ctx, ed, ud, od, loc)
				}
			}

			if loc.Event != "" {
				if isTrackerEventMatch(ed.Type, loc.Event) {
					e.eventTracker(ctx, ed, ud, od, loc)
				}
			}
		}
	}
}

func isTrackerEventMatch(eventType, locEvent string) bool {
	if eventType == "gpsantcut" && locEvent == "gpscut" {
		return true
	}
	if eventType == "dtc" && strings.HasPrefix(locEvent, "dtc") {
		return true
	}
	switch eventType {
	case "sos", "bracon", "bracoff", "dismount", "disassem", "door",
		"mandown", "shock", "tow", "haccel", "hbrake", "hcorn",
		"pwrcut", "lowdc", "lowbat", "jamming":
		return locEvent == eventType
	}
	return false
}

func (e *EventEngine) eventTracker(ctx context.Context, ed UserEventRow, ud EventUserRow, od EventObjectRow, loc EventLoc) {
	_ = e.getEventStatus(ctx, ed.EventID, loc.IMEI)
	ed.EventDesc = ed.Name
	if ed.Type == "dtc" {
		codes := strings.TrimPrefix(loc.Event, "dtc:")
		codes = strings.ReplaceAll(codes, ",", ", ")
		ed.EventDesc += " (" + codes + ")"
	}
	e.EventNotify(ctx, ed, ud, od, loc)
}

func (e *EventEngine) eventConnection(ctx context.Context, ed UserEventRow, ud EventUserRow, od EventObjectRow, loc EventLoc) {
	now := e.cfg.Now()
	tServer, ok := ParseTimeInLocation(loc.DtServer, e.cfg.Loc())
	if !ok {
		return
	}

	if ed.Type == "connyes" {
		cutoff := now.Add(-time.Duration(e.cfg.ConnectionTimeout) * time.Minute)
		if !tServer.Before(cutoff) {
			if e.getEventStatus(ctx, ed.EventID, loc.IMEI) == "-1" {
				e.setEventStatus(ctx, ed.EventID, loc.IMEI, "1")
				loc.DtTracker = loc.DtServer
				ed.EventDesc = ed.Name
				e.EventNotify(ctx, ed, ud, od, loc)
			}
		} else if e.getEventStatus(ctx, ed.EventID, loc.IMEI) != "-1" {
			e.setEventStatus(ctx, ed.EventID, loc.IMEI, "-1")
		}
		return
	}

	if ed.Type == "connno" {
		mins, _ := strconv.Atoi(strings.TrimSpace(ed.CheckedValue))
		cutoff := now.Add(-time.Duration(mins) * time.Minute)
		if tServer.Before(cutoff) {
			if e.getEventStatus(ctx, ed.EventID, loc.IMEI) == "-1" {
				e.setEventStatus(ctx, ed.EventID, loc.IMEI, "1")
				loc.DtTracker = loc.DtServer
				ed.EventDesc = ed.Name
				e.EventNotify(ctx, ed, ud, od, loc)
			}
		} else if e.getEventStatus(ctx, ed.EventID, loc.IMEI) != "-1" {
			e.setEventStatus(ctx, ed.EventID, loc.IMEI, "-1")
		}
	}
}

func (e *EventEngine) eventGPS(ctx context.Context, ed UserEventRow, ud EventUserRow, od EventObjectRow, loc EventLoc) {
	if ed.Type == "gpsyes" {
		if loc.LocValid == 1 {
			if e.getEventStatus(ctx, ed.EventID, loc.IMEI) == "-1" {
				e.setEventStatus(ctx, ed.EventID, loc.IMEI, "1")
				loc.DtTracker = loc.DtServer
				ed.EventDesc = ed.Name
				e.EventNotify(ctx, ed, ud, od, loc)
			}
		} else if e.getEventStatus(ctx, ed.EventID, loc.IMEI) != "-1" {
			e.setEventStatus(ctx, ed.EventID, loc.IMEI, "-1")
		}
		return
	}

	if ed.Type == "gpsno" {
		mins, _ := strconv.Atoi(strings.TrimSpace(ed.CheckedValue))
		cutoff := e.cfg.Now().Add(-time.Duration(mins) * time.Minute)
		tTracker, ok := ParseTimeInLocation(loc.DtTracker, e.cfg.Loc())
		if loc.LocValid == 0 && ok && tTracker.Before(cutoff) {
			if e.getEventStatus(ctx, ed.EventID, loc.IMEI) == "-1" {
				e.setEventStatus(ctx, ed.EventID, loc.IMEI, "1")
				loc.DtTracker = loc.DtServer
				ed.EventDesc = ed.Name
				e.EventNotify(ctx, ed, ud, od, loc)
			}
		} else if e.getEventStatus(ctx, ed.EventID, loc.IMEI) != "-1" {
			e.setEventStatus(ctx, ed.EventID, loc.IMEI, "-1")
		}
	}
}

func (e *EventEngine) eventStoppedMovingEngidle(ctx context.Context, ed UserEventRow, ud EventUserRow, od EventObjectRow, loc EventLoc) {
	tzLoc := e.cfg.Loc()
	dtLastStop := ParseUnixInLocation(loc.DtLastStop, tzLoc)
	dtLastIdle := ParseUnixInLocation(loc.DtLastIdle, tzLoc)
	dtLastMove := ParseUnixInLocation(loc.DtLastMove, tzLoc)

	if dtLastStop <= 0 && dtLastMove <= 0 {
		return
	}

	mins, _ := strconv.Atoi(strings.TrimSpace(ed.CheckedValue))
	cutoffUnix := e.cfg.Now().Add(-time.Duration(mins) * time.Minute).Unix()

	var triggered bool
	switch ed.Type {
	case "stopped":
		triggered = dtLastStop >= dtLastMove && dtLastStop > 0 && dtLastStop < cutoffUnix
	case "moving":
		triggered = dtLastStop < dtLastMove && dtLastMove > 0 && dtLastMove < cutoffUnix
	case "engidle":
		triggered = dtLastIdle > 0 && dtLastStop <= dtLastIdle && dtLastMove <= dtLastIdle && dtLastIdle < cutoffUnix
	}

	if triggered {
		if e.getEventStatus(ctx, ed.EventID, loc.IMEI) == "-1" {
			e.setEventStatus(ctx, ed.EventID, loc.IMEI, "1")
			loc.DtTracker = loc.DtServer
			ed.EventDesc = ed.Name
			e.EventNotify(ctx, ed, ud, od, loc)
		}
	} else if e.getEventStatus(ctx, ed.EventID, loc.IMEI) != "-1" {
		e.setEventStatus(ctx, ed.EventID, loc.IMEI, "-1")
	}
}

func (e *EventEngine) eventOverspeed(ctx context.Context, ed UserEventRow, ud EventUserRow, od EventObjectRow, loc EventLoc) {
	unitDist := ParseUserDistanceUnit(ud.Units)
	speed := ConvSpeedUnits(loc.Speed, "km", unitDist)
	limit, _ := strconv.ParseFloat(strings.TrimSpace(ed.CheckedValue), 64)

	if speed > limit {
		if e.getEventStatus(ctx, ed.EventID, loc.IMEI) == "-1" {
			e.setEventStatus(ctx, ed.EventID, loc.IMEI, "1")
			ed.EventDesc = ed.Name
			e.EventNotify(ctx, ed, ud, od, loc)
		}
	} else if e.getEventStatus(ctx, ed.EventID, loc.IMEI) != "-1" {
		e.setEventStatus(ctx, ed.EventID, loc.IMEI, "-1")
	}
}

func (e *EventEngine) eventUnderspeed(ctx context.Context, ed UserEventRow, ud EventUserRow, od EventObjectRow, loc EventLoc) {
	unitDist := ParseUserDistanceUnit(ud.Units)
	speed := ConvSpeedUnits(loc.Speed, "km", unitDist)
	limit, _ := strconv.ParseFloat(strings.TrimSpace(ed.CheckedValue), 64)

	if speed < limit {
		if e.getEventStatus(ctx, ed.EventID, loc.IMEI) == "-1" {
			e.setEventStatus(ctx, ed.EventID, loc.IMEI, "1")
			ed.EventDesc = ed.Name
			e.EventNotify(ctx, ed, ud, od, loc)
		}
	} else if e.getEventStatus(ctx, ed.EventID, loc.IMEI) != "-1" {
		e.setEventStatus(ctx, ed.EventID, loc.IMEI, "-1")
	}
}

type routeRow struct {
	RouteID        int
	RouteName      string
	RoutePoints    string
	RouteDeviation float64
}

type zoneRow struct {
	ZoneID       int
	ZoneName     string
	ZoneVertices string
}

func (e *EventEngine) loadRoutes(ctx context.Context, userID int, idCSV string) []routeRow {
	ids := parseIntIDList(idCSV)
	if len(ids) == 0 {
		return nil
	}
	q := fmt.Sprintf(`SELECT route_id, route_name, route_points, route_deviation FROM gs_user_routes WHERE user_id=? AND route_id IN (%s)`, strings.Join(ids, ","))
	rows, err := e.db.QueryContext(ctx, q, userID)
	if err != nil {
		return nil
	}
	defer rows.Close()

	var list []routeRow
	for rows.Next() {
		var r routeRow
		var name, pts sql.NullString
		var dev sql.NullFloat64
		if err := rows.Scan(&r.RouteID, &name, &pts, &dev); err == nil {
			r.RouteName = name.String
			r.RoutePoints = pts.String
			r.RouteDeviation = dev.Float64
			list = append(list, r)
		}
	}
	return list
}

func (e *EventEngine) loadZones(ctx context.Context, userID int, idCSV string) []zoneRow {
	ids := parseIntIDList(idCSV)
	if len(ids) == 0 {
		return nil
	}
	q := fmt.Sprintf(`SELECT zone_id, zone_name, zone_vertices FROM gs_user_zones WHERE user_id=? AND zone_id IN (%s)`, strings.Join(ids, ","))
	rows, err := e.db.QueryContext(ctx, q, userID)
	if err != nil {
		return nil
	}
	defer rows.Close()

	var list []zoneRow
	for rows.Next() {
		var z zoneRow
		var name, verts sql.NullString
		if err := rows.Scan(&z.ZoneID, &name, &verts); err == nil {
			z.ZoneName = name.String
			z.ZoneVertices = verts.String
			list = append(list, z)
		}
	}
	return list
}

func (e *EventEngine) eventRouteIn(ctx context.Context, ed UserEventRow, ud EventUserRow, od EventObjectRow, loc EventLoc) {
	unitDist := ParseUserDistanceUnit(ud.Units)
	eventStatus := e.getEventStatus(ctx, ed.EventID, loc.IMEI)

	var exists int
	_ = e.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM gs_user_routes WHERE route_id=?`, eventStatus).Scan(&exists)
	if exists == 0 {
		e.setEventStatus(ctx, ed.EventID, loc.IMEI, "-1")
		eventStatus = "-1"
	}

	for _, route := range e.loadRoutes(ctx, ed.UserID, ed.Routes) {
		dist := ConvDistanceUnits(IsPointOnLine(route.RoutePoints, loc.Lat, loc.Lng), "km", unitDist)
		routeIDStr := strconv.Itoa(route.RouteID)
		if dist <= route.RouteDeviation {
			if eventStatus == "-1" {
				e.setEventStatus(ctx, ed.EventID, loc.IMEI, routeIDStr)
				eventStatus = routeIDStr
				ed.EventDesc = ed.Name + " (" + route.RouteName + ")"
				ed.RouteName = route.RouteName
				e.EventNotify(ctx, ed, ud, od, loc)
			}
		} else if eventStatus == routeIDStr {
			e.setEventStatus(ctx, ed.EventID, loc.IMEI, "-1")
			eventStatus = "-1"
		}
	}
}

func (e *EventEngine) eventRouteOut(ctx context.Context, ed UserEventRow, ud EventUserRow, od EventObjectRow, loc EventLoc) {
	unitDist := ParseUserDistanceUnit(ud.Units)
	eventStatus := e.getEventStatus(ctx, ed.EventID, loc.IMEI)

	var exists int
	_ = e.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM gs_user_routes WHERE route_id=?`, eventStatus).Scan(&exists)
	if exists == 0 {
		e.setEventStatus(ctx, ed.EventID, loc.IMEI, "-1")
		eventStatus = "-1"
	}

	for _, route := range e.loadRoutes(ctx, ed.UserID, ed.Routes) {
		dist := ConvDistanceUnits(IsPointOnLine(route.RoutePoints, loc.Lat, loc.Lng), "km", unitDist)
		routeIDStr := strconv.Itoa(route.RouteID)
		if dist < route.RouteDeviation {
			if eventStatus == "-1" {
				e.setEventStatus(ctx, ed.EventID, loc.IMEI, routeIDStr)
				eventStatus = routeIDStr
			}
		} else if eventStatus == routeIDStr {
			e.setEventStatus(ctx, ed.EventID, loc.IMEI, "-1")
			eventStatus = "-1"
			ed.EventDesc = ed.Name + " (" + route.RouteName + ")"
			ed.RouteName = route.RouteName
			e.EventNotify(ctx, ed, ud, od, loc)
		}
	}
}

func (e *EventEngine) eventZoneIn(ctx context.Context, ed UserEventRow, ud EventUserRow, od EventObjectRow, loc EventLoc) {
	eventStatus := e.getEventStatus(ctx, ed.EventID, loc.IMEI)

	var exists int
	_ = e.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM gs_user_zones WHERE zone_id=?`, eventStatus).Scan(&exists)
	if exists == 0 {
		e.setEventStatus(ctx, ed.EventID, loc.IMEI, "-1")
		eventStatus = "-1"
	}

	for _, zone := range e.loadZones(ctx, ed.UserID, ed.Zones) {
		zoneIDStr := strconv.Itoa(zone.ZoneID)
		if IsPointInPolygon(zone.ZoneVertices, loc.Lat, loc.Lng) {
			if eventStatus == "-1" {
				e.setEventStatus(ctx, ed.EventID, loc.IMEI, zoneIDStr)
				eventStatus = zoneIDStr
				ed.EventDesc = ed.Name + " (" + zone.ZoneName + ")"
				ed.ZoneName = zone.ZoneName
				e.EventNotify(ctx, ed, ud, od, loc)
			}
		} else if eventStatus == zoneIDStr {
			e.setEventStatus(ctx, ed.EventID, loc.IMEI, "-1")
			eventStatus = "-1"
		}
	}
}

func (e *EventEngine) eventZoneOut(ctx context.Context, ed UserEventRow, ud EventUserRow, od EventObjectRow, loc EventLoc) {
	eventStatus := e.getEventStatus(ctx, ed.EventID, loc.IMEI)

	var exists int
	_ = e.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM gs_user_zones WHERE zone_id=?`, eventStatus).Scan(&exists)
	if exists == 0 {
		e.setEventStatus(ctx, ed.EventID, loc.IMEI, "-1")
		eventStatus = "-1"
	}

	for _, zone := range e.loadZones(ctx, ed.UserID, ed.Zones) {
		zoneIDStr := strconv.Itoa(zone.ZoneID)
		if IsPointInPolygon(zone.ZoneVertices, loc.Lat, loc.Lng) {
			if eventStatus == "-1" {
				e.setEventStatus(ctx, ed.EventID, loc.IMEI, zoneIDStr)
				eventStatus = zoneIDStr
			}
		} else if eventStatus == zoneIDStr {
			e.setEventStatus(ctx, ed.EventID, loc.IMEI, "-1")
			eventStatus = "-1"
			ed.EventDesc = ed.Name + " (" + zone.ZoneName + ")"
			ed.ZoneName = zone.ZoneName
			e.EventNotify(ctx, ed, ud, od, loc)
		}
	}
}

type paramCond struct {
	Src string     `json:"src"`
	Cn  string     `json:"cn"`
	Val FlexString `json:"val"`
}

func compareCondition(cn, valStr, targetStr string, prevValStr string, hasPrev bool) bool {
	if cn == "grp" || cn == "lwp" {
		if !hasPrev {
			return false
		}
		vCur, err1 := strconv.ParseFloat(valStr, 64)
		vPrev, err2 := strconv.ParseFloat(prevValStr, 64)
		tVal, err3 := strconv.ParseFloat(strings.TrimSpace(strings.ReplaceAll(targetStr, "%", "")), 64)
		if err1 != nil || err2 != nil || err3 != nil || vPrev == 0 {
			return false
		}
		if cn == "grp" && vCur > vPrev {
			pct := math.Abs((vCur - vPrev) / vPrev * 100)
			return pct > tVal
		}
		if cn == "lwp" && vCur < vPrev {
			pct := math.Abs((vCur - vPrev) / vPrev * 100)
			return pct > tVal
		}
		return false
	}

	vCur, err1 := strconv.ParseFloat(valStr, 64)
	tVal, err2 := strconv.ParseFloat(strings.TrimSpace(targetStr), 64)

	switch cn {
	case "eq":
		if err1 == nil && err2 == nil {
			return vCur == tVal
		}
		return valStr == targetStr
	case "gr":
		if err1 == nil && err2 == nil {
			return vCur > tVal
		}
		return valStr > targetStr
	case "lw":
		if err1 == nil && err2 == nil {
			return vCur < tVal
		}
		return valStr < targetStr
	}
	return false
}

func (e *EventEngine) eventParam(ctx context.Context, ed UserEventRow, ud EventUserRow, od EventObjectRow, loc EventLoc, locPrev ObjectRow) {
	var conds []paramCond
	if err := json.Unmarshal([]byte(ed.CheckedValue), &conds); err != nil || len(conds) == 0 {
		return
	}
	unitDist := ParseUserDistanceUnit(ud.Units)
	allMet := true

	for _, c := range conds {
		var curVal, prevVal string
		var hasPrev bool
		if c.Src == "speed" {
			curVal = strconv.FormatFloat(ConvSpeedUnits(loc.Speed, "km", unitDist), 'f', -1, 64)
			prevVal = strconv.FormatFloat(ConvSpeedUnits(locPrev.Speed, "km", unitDist), 'f', -1, 64)
			hasPrev = true
		} else {
			v, ok := loc.Params[c.Src]
			if !ok {
				allMet = false
				break
			}
			curVal = fmt.Sprintf("%v", v)
			if vp, okp := locPrev.Params[c.Src]; okp {
				prevVal = fmt.Sprintf("%v", vp)
				hasPrev = true
			}
		}
		if !compareCondition(c.Cn, curVal, string(c.Val), prevVal, hasPrev) {
			allMet = false
			break
		}
	}

	if allMet {
		if e.getEventStatus(ctx, ed.EventID, loc.IMEI) == "-1" {
			e.setEventStatus(ctx, ed.EventID, loc.IMEI, "1")
			ed.EventDesc = ed.Name
			e.EventNotify(ctx, ed, ud, od, loc)
		}
	} else if e.getEventStatus(ctx, ed.EventID, loc.IMEI) != "-1" {
		e.setEventStatus(ctx, ed.EventID, loc.IMEI, "-1")
	}
}

func (e *EventEngine) eventSensor(ctx context.Context, ed UserEventRow, ud EventUserRow, od EventObjectRow, loc EventLoc, locPrev ObjectRow) {
	var conds []paramCond
	if err := json.Unmarshal([]byte(ed.CheckedValue), &conds); err != nil || len(conds) == 0 {
		return
	}
	sensors, err := e.processor.GetObjectSensors(ctx, loc.IMEI)
	if err != nil || len(sensors) == 0 {
		return
	}

	unitDist := ParseUserDistanceUnit(ud.Units)
	allMet := true

	for _, c := range conds {
		var curVal, prevVal string
		var hasPrev bool
		if c.Src == "speed" {
			curVal = strconv.FormatFloat(ConvSpeedUnits(loc.Speed, "km", unitDist), 'f', -1, 64)
			prevVal = strconv.FormatFloat(ConvSpeedUnits(locPrev.Speed, "km", unitDist), 'f', -1, 64)
			hasPrev = true
		} else {
			var matched *ObjectSensor
			for i := range sensors {
				if sensors[i].Name == c.Src {
					matched = &sensors[i]
				}
			}
			if matched == nil {
				allMet = false
				break
			}
			if _, ok := loc.Params[matched.Param]; !ok {
				allMet = false
				break
			}
			curVal = GetSensorValue(loc.Params, *matched).Value
			if _, okp := locPrev.Params[matched.Param]; okp {
				prevVal = GetSensorValue(locPrev.Params, *matched).Value
				hasPrev = true
			}
		}
		if !compareCondition(c.Cn, curVal, string(c.Val), prevVal, hasPrev) {
			allMet = false
			break
		}
	}

	if allMet {
		if e.getEventStatus(ctx, ed.EventID, loc.IMEI) == "-1" {
			e.setEventStatus(ctx, ed.EventID, loc.IMEI, "1")
			ed.EventDesc = ed.Name
			e.EventNotify(ctx, ed, ud, od, loc)
		}
	} else if e.getEventStatus(ctx, ed.EventID, loc.IMEI) != "-1" {
		e.setEventStatus(ctx, ed.EventID, loc.IMEI, "-1")
	}
}

func (e *EventEngine) eventDriverChange(ctx context.Context, ed UserEventRow, ud EventUserRow, od EventObjectRow, loc EventLoc, locPrev ObjectRow) {
	sensors, err := e.processor.GetObjectSensors(ctx, loc.IMEI)
	if err != nil {
		return
	}
	for _, s := range sensors {
		if s.Type == "da" {
			curVal := GetSensorValue(loc.Params, s).Value
			prevVal := GetSensorValue(locPrev.Params, s).Value
			if curVal != prevVal {
				ed.EventDesc = ed.Name
				e.EventNotify(ctx, ed, ud, od, loc)
			}
			break
		}
	}
}

func (e *EventEngine) eventTrailerChange(ctx context.Context, ed UserEventRow, ud EventUserRow, od EventObjectRow, loc EventLoc, locPrev ObjectRow) {
	sensors, err := e.processor.GetObjectSensors(ctx, loc.IMEI)
	if err != nil {
		return
	}
	for _, s := range sensors {
		if s.Type == "ta" {
			curVal := GetSensorValue(loc.Params, s).Value
			prevVal := GetSensorValue(locPrev.Params, s).Value
			if curVal != prevVal {
				ed.EventDesc = ed.Name
				e.EventNotify(ctx, ed, ud, od, loc)
			}
			break
		}
	}
}

// EventNotify replicates event_notify($ed, $ud, $od, $loc) from server/s_events.php
func (e *EventEngine) EventNotify(ctx context.Context, ed UserEventRow, ud EventUserRow, od EventObjectRow, loc EventLoc) {
	imei := loc.IMEI

	// Check object active
	if od.Active != "true" {
		var active sql.NullString
		if err := e.db.QueryRowContext(ctx, `SELECT active FROM gs_objects WHERE imei=? LIMIT 1`, imei).Scan(&active); err != nil || active.String != "true" {
			return
		}
	}

	dtCheck := ApplyUserTimezoneFromLocation(loc.DtServer, e.cfg.Loc(), ud.Timezone, ud.DST, ud.DSTStart, ud.DSTEnd)
	if !CheckEventWeekDays(dtCheck, ed.WeekDays) {
		return
	}
	if !CheckEventDayTime(dtCheck, ed.DayTime) {
		return
	}
	ed, ok := e.checkEventRouteTrigger(ctx, ed, ud, loc)
	if !ok {
		return
	}
	ed, ok = e.checkEventZoneTrigger(ctx, ed, ud, loc)
	if !ok {
		return
	}
	if !e.checkEventDurationFromLast(ctx, ed, imei) {
		return
	}
	_, _ = e.db.ExecContext(ctx,
		`UPDATE gs_user_events_status SET dt_server=? WHERE event_id=? AND imei=?`,
		e.cfg.NowStr(), ed.EventID, imei,
	)

	atomic.AddUint64(&e.stats.EventsTriggered, 1)
	paramsJSON, _ := json.Marshal(loc.Params)

	// Insert into gs_user_last_events_data
	_, _ = e.db.ExecContext(ctx, `
		INSERT INTO gs_user_last_events_data (
			user_id, type, event_desc, notify_system, notify_push,
			notify_arrow, notify_arrow_color, notify_ohc, notify_ohc_color,
			imei, name, dt_server, dt_tracker, lat, lng, altitude, angle, speed, params
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		ed.UserID, ed.Type, ed.EventDesc, ed.NotifySystem, ed.NotifyPush,
		ed.NotifyArrow, ed.NotifyArrowColor, ed.NotifyOHC, ed.NotifyOHCColor,
		od.IMEI, od.Name, loc.DtServer, loc.DtTracker, loc.Lat, loc.Lng, loc.Altitude, loc.Angle, loc.Speed, string(paramsJSON),
	)

	// Insert into gs_user_events_data
	_, _ = e.db.ExecContext(ctx, `
		INSERT INTO gs_user_events_data (
			user_id, type, event_desc, imei, name,
			dt_server, dt_tracker, lat, lng, altitude, angle, speed, params
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		ed.UserID, ed.Type, ed.EventDesc, od.IMEI, od.Name,
		loc.DtServer, loc.DtTracker, loc.Lat, loc.Lng, loc.Altitude, loc.Angle, loc.Speed, string(paramsJSON),
	)

	// Send webhook
	if ed.WebhookSend == "true" && ed.WebhookURL != "" {
		unitDist := ParseUserDistanceUnit(ud.Units)
		speed := ConvSpeedUnits(loc.Speed, "km", unitDist)
		driverName := e.getObjectDriverName(ctx, ud.ID, od.IMEI, od.DriverID, loc.Params)
		trailerName := e.getObjectTrailerName(ctx, ud.ID, od.IMEI, od.TrailerID, loc.Params)
		odometer := math.Floor(ConvDistanceUnits(math.Floor(od.Odometer), "km", unitDist))
		engHours := od.EngineHours / 3600

		q := url.Values{}
		q.Set("username", ud.Username)
		q.Set("name", od.Name)
		q.Set("imei", od.IMEI)
		q.Set("type", ed.Type)
		q.Set("desc", ed.EventDesc)
		if ed.ZoneName != "" {
			q.Set("zone_name", ed.ZoneName)
		}
		if ed.RouteName != "" {
			q.Set("route_name", ed.RouteName)
		}
		q.Set("lat", strconv.FormatFloat(loc.Lat, 'f', -1, 64))
		q.Set("lng", strconv.FormatFloat(loc.Lng, 'f', -1, 64))
		q.Set("speed", strconv.FormatFloat(speed, 'f', -1, 64))
		q.Set("altitude", strconv.FormatFloat(loc.Altitude, 'f', -1, 64))
		q.Set("angle", strconv.FormatFloat(loc.Angle, 'f', -1, 64))
		q.Set("dt_server", loc.DtServer)
		q.Set("dt_tracker", loc.DtTracker)
		q.Set("tr_model", od.Model)
		q.Set("vin", od.VIN)
		q.Set("plate_number", od.PlateNumber)
		q.Set("sim_number", od.SimNumber)
		q.Set("driver_name", driverName)
		q.Set("trailer_name", trailerName)
		q.Set("odometer", strconv.FormatFloat(odometer, 'f', 0, 64))
		q.Set("eng_hours", strconv.FormatInt(engHours, 10))

		sep := "?"
		if strings.Contains(ed.WebhookURL, "?") {
			sep = "&"
		}
		e.notifier.SendWebhookQueue(ctx, ed.WebhookURL+sep+q.Encode())
	}

	// Send CMD
	if ed.CMDSend == "true" {
		if ed.CMDGateway == "gprs" {
			e.notifier.SendObjectGPRSCommand(ctx, ed.UserID, imei, ed.EventDesc, ed.CMDType, ed.CMDString)
		} else if ed.CMDGateway == "sms" {
			e.notifier.SendObjectSMSCommand(ctx, ed.UserID, imei, ed.EventDesc, ed.CMDString)
		}
	}

	// Send Push notification
	if ed.NotifyPush == "true" {
		e.notifier.SendPushQueue(ctx, ud.PushNotifyIdentifier, "event", "")
		subRows, err := e.db.QueryContext(ctx,
			`SELECT privileges, push_notify_identifier FROM gs_users WHERE manager_id=? AND privileges LIKE '%subuser%'`,
			ed.UserID,
		)
		if err == nil {
			for subRows.Next() {
				var privJSON, pushID sql.NullString
				if err := subRows.Scan(&privJSON, &pushID); err == nil && pushID.String != "" {
					var priv map[string]interface{}
					if json.Unmarshal([]byte(privJSON.String), &priv) == nil {
						if imeiVal, ok := priv["imei"]; ok {
							for _, subIMEI := range strings.Split(fmt.Sprintf("%v", imeiVal), ",") {
								if strings.EqualFold(strings.TrimSpace(subIMEI), imei) {
									e.notifier.SendPushQueue(ctx, pushID.String, "event", "")
									break
								}
							}
						}
					}
				}
			}
			_ = subRows.Close()
		}
	}

	// Send Email notification
	if ed.NotifyEmail == "true" && strings.TrimSpace(ed.NotifyEmailAddress) != "" && e.notifier.CheckUserUsage(ctx, ed.UserID, "email") {
		tpl := e.eventNotifyTemplate(ctx, "email", ed, ud, od, loc)
		if e.notifier.SendEmailQueue(ctx, ed.NotifyEmailAddress, tpl.Subject, tpl.Message, true) {
			e.notifier.UpdateUserUsage(ctx, ed.UserID, 0, 1, 0, 0)
		}
	}

	// Send SMS notification
	if ed.NotifySMS == "true" && strings.TrimSpace(ed.NotifySMSNumber) != "" && e.notifier.CheckUserUsage(ctx, ed.UserID, "sms") {
		tpl := e.eventNotifyTemplate(ctx, "sms", ed, ud, od, loc)
		sent := false
		if ud.SMSGateway == "true" {
			if ud.SMSGatewayType == "http" {
				sent = e.notifier.SendSMSHTTPQueue(ctx, ud.SMSGatewayURL, "", ed.NotifySMSNumber, tpl.Message)
			} else if ud.SMSGatewayType == "app" {
				sent = e.notifier.SendSMSAPP(ctx, ud.SMSGatewayIdentifier, "", ed.NotifySMSNumber, tpl.Message) > 0
			}
		} else if ud.SMSGatewayServer == "true" && e.cfg.SMSGateway {
			if e.cfg.SMSGatewayType == "http" {
				sent = e.notifier.SendSMSHTTPQueue(ctx, e.cfg.SMSGatewayURL, e.cfg.SMSGatewayNumberFilter, ed.NotifySMSNumber, tpl.Message)
			} else if e.cfg.SMSGatewayType == "app" {
				sent = e.notifier.SendSMSAPP(ctx, e.cfg.SMSGatewayIdentifier, e.cfg.SMSGatewayNumberFilter, ed.NotifySMSNumber, tpl.Message) > 0
			}
		}
		if sent {
			e.notifier.UpdateUserUsage(ctx, ed.UserID, 0, 0, 1, 0)
		}
	}
}

func (e *EventEngine) eventNotifyTemplate(ctx context.Context, tplType string, ed UserEventRow, ud EventUserRow, od EventObjectRow, loc EventLoc) EmailTemplate {
	var tpl EmailTemplate
	var templateID int
	if tplType == "email" {
		tpl = e.notifier.GetDefaultTemplate(ctx, "event_email", ud.Language)
		templateID = ed.EmailTemplateID
	} else {
		tpl = e.notifier.GetDefaultTemplate(ctx, "event_sms", ud.Language)
		templateID = ed.SMSTemplateID
	}

	if templateID > 0 {
		var subj, msg sql.NullString
		if err := e.db.QueryRowContext(ctx,
			`SELECT subject, message FROM gs_user_templates WHERE template_id=? LIMIT 1`,
			templateID,
		).Scan(&subj, &msg); err == nil {
			if subj.String != "" {
				tpl.Subject = subj.String
			}
			if msg.String != "" {
				tpl.Message = msg.String
			}
		}
	}

	gMap := fmt.Sprintf("https://maps.google.com/maps?q=%s,%s&t=m",
		strconv.FormatFloat(loc.Lat, 'f', -1, 64),
		strconv.FormatFloat(loc.Lng, 'f', -1, 64),
	)
	dtServer := ApplyUserTimezoneFromLocation(loc.DtServer, e.cfg.Loc(), ud.Timezone, ud.DST, ud.DSTStart, ud.DSTEnd)
	dtTracker := ApplyUserTimezoneFromLocation(loc.DtTracker, e.cfg.Loc(), ud.Timezone, ud.DST, ud.DSTStart, ud.DSTEnd)

	unitDist := ParseUserDistanceUnit(ud.Units)
	speed := fmt.Sprintf("%s %s", strconv.FormatFloat(ConvSpeedUnits(loc.Speed, "km", unitDist), 'f', 0, 64), SpeedUnitLabel(unitDist))
	driverName := e.getObjectDriverName(ctx, ud.ID, od.IMEI, od.DriverID, loc.Params)
	trailerName := e.getObjectTrailerName(ctx, ud.ID, od.IMEI, od.TrailerID, loc.Params)

	var address, odometerStr, engHoursStr string
	if strings.Contains(tpl.Subject, "%ADDRESS%") || strings.Contains(tpl.Message, "%ADDRESS%") {
		address = e.processor.GeocoderGetAddress(ctx, loc.Lat, loc.Lng)
	}
	if strings.Contains(tpl.Subject, "%ODOMETER%") || strings.Contains(tpl.Message, "%ODOMETER%") {
		odometerStr = strconv.FormatFloat(math.Floor(ConvDistanceUnits(math.Floor(od.Odometer), "km", unitDist)), 'f', 0, 64)
	}
	if strings.Contains(tpl.Subject, "%ENG_HOURS%") || strings.Contains(tpl.Message, "%ENG_HOURS%") {
		engHoursStr = GetTimeDetails(od.EngineHours, false)
	}

	replacer := strings.NewReplacer(
		"%NAME%", od.Name,
		"%IMEI%", od.IMEI,
		"%EVENT%", ed.EventDesc,
		"%ZONE%", ed.ZoneName,
		"%ROUTE%", ed.RouteName,
		"%LAT%", strconv.FormatFloat(loc.Lat, 'f', -1, 64),
		"%LNG%", strconv.FormatFloat(loc.Lng, 'f', -1, 64),
		"%ADDRESS%", address,
		"%SPEED%", speed,
		"%ALT%", strconv.FormatFloat(loc.Altitude, 'f', -1, 64),
		"%ANGLE%", strconv.FormatFloat(loc.Angle, 'f', -1, 64),
		"%DT_POS%", dtTracker,
		"%DT_SER%", dtServer,
		"%G_MAP%", gMap,
		"%TR_MODEL%", od.Model,
		"%VIN%", od.VIN,
		"%PL_NUM%", od.PlateNumber,
		"%SIM_NUMBER%", od.SimNumber,
		"%DRIVER%", driverName,
		"%TRAILER%", trailerName,
		"%ODOMETER%", odometerStr,
		"%ENG_HOURS%", engHoursStr,
	)

	tpl.Subject = replacer.Replace(tpl.Subject)
	tpl.Message = replacer.Replace(tpl.Message)
	return tpl
}

func (e *EventEngine) getObjectDriverName(ctx context.Context, userID int, imei string, driverID int, params map[string]interface{}) string {
	if driverID == -1 {
		return ""
	}
	var name sql.NullString
	if driverID == 0 {
		sensors, _ := e.processor.GetObjectSensors(ctx, imei)
		for _, s := range sensors {
			if s.Type == "da" {
				assignID := strings.ToUpper(GetSensorValue(params, s).Value)
				_ = e.db.QueryRowContext(ctx,
					`SELECT driver_name FROM gs_user_object_drivers WHERE UPPER(driver_assign_id)=? AND user_id=? LIMIT 1`,
					assignID, userID,
				).Scan(&name)
				return name.String
			}
		}
		return ""
	}
	_ = e.db.QueryRowContext(ctx,
		`SELECT driver_name FROM gs_user_object_drivers WHERE user_id=? AND driver_id=? LIMIT 1`,
		userID, driverID,
	).Scan(&name)
	return name.String
}

func (e *EventEngine) getObjectTrailerName(ctx context.Context, userID int, imei string, trailerID int, params map[string]interface{}) string {
	if trailerID == -1 {
		return ""
	}
	var name sql.NullString
	if trailerID == 0 {
		sensors, _ := e.processor.GetObjectSensors(ctx, imei)
		for _, s := range sensors {
			if s.Type == "ta" {
				assignID := strings.ToUpper(GetSensorValue(params, s).Value)
				_ = e.db.QueryRowContext(ctx,
					`SELECT trailer_name FROM gs_user_object_trailers WHERE UPPER(trailer_assign_id)=? AND user_id=? LIMIT 1`,
					assignID, userID,
				).Scan(&name)
				return name.String
			}
		}
		return ""
	}
	_ = e.db.QueryRowContext(ctx,
		`SELECT trailer_name FROM gs_user_object_trailers WHERE user_id=? AND trailer_id=? LIMIT 1`,
		userID, trailerID,
	).Scan(&name)
	return name.String
}

func (e *EventEngine) getEventStatus(ctx context.Context, eventID int, imei string) string {
	var status sql.NullString
	err := e.db.QueryRowContext(ctx,
		`SELECT event_status FROM gs_user_events_status WHERE event_id=? AND imei=? LIMIT 1`,
		eventID, imei,
	).Scan(&status)
	if err == sql.ErrNoRows {
		_, _ = e.db.ExecContext(ctx,
			`INSERT INTO gs_user_events_status (event_id, imei, event_status) VALUES (?, ?, '-1')`,
			eventID, imei,
		)
		return "-1"
	}
	if err != nil || status.String == "" {
		return "-1"
	}
	return status.String
}

func (e *EventEngine) setEventStatus(ctx context.Context, eventID int, imei, value string) {
	_, _ = e.db.ExecContext(ctx,
		`UPDATE gs_user_events_status SET event_status=? WHERE event_id=? AND imei=?`,
		value, eventID, imei,
	)
}

func (e *EventEngine) checkEventDurationFromLast(ctx context.Context, ed UserEventRow, imei string) bool {
	if ed.DurationFromLastEvent != "true" {
		return true
	}
	var dtServer sql.NullString
	err := e.db.QueryRowContext(ctx,
		`SELECT CAST(dt_server AS CHAR) FROM gs_user_events_status WHERE event_id=? AND imei=? LIMIT 1`,
		ed.EventID, imei,
	).Scan(&dtServer)
	if err != nil {
		return true
	}
	tPrev, ok := ParseTimeInLocation(dtServer.String, e.cfg.Loc())
	if !ok {
		return true
	}
	cutoff := e.cfg.Now().Add(-time.Duration(ed.DurationFromLastEventMinutes) * time.Minute)
	return tPrev.Before(cutoff)
}

// CheckEventWeekDays replicates check_event_week_days($dt_check, $week_days)
func CheckEventWeekDays(dtCheck, weekDays string) bool {
	if strings.TrimSpace(weekDays) == "" {
		return true
	}
	t, ok := ParseTrackerTime(dtCheck)
	if !ok {
		return true
	}
	days := strings.Split(weekDays, ",")
	dow := int(t.Weekday()) // 0=Sun .. 6=Sat (same as PHP gmdate('w'))
	if dow >= len(days) {
		return false
	}
	return strings.TrimSpace(days[dow]) == "true"
}

// CheckEventDayTime replicates check_event_day_time($dt_check, $day_time)
func CheckEventDayTime(dtCheck, dayTimeJSON string) bool {
	if strings.TrimSpace(dayTimeJSON) == "" {
		return true
	}
	var dt map[string]interface{}
	if err := json.Unmarshal([]byte(dayTimeJSON), &dt); err != nil || dt == nil {
		return true
	}
	if !jsonBool(dt["dt"]) {
		return true
	}

	t, ok := ParseTrackerTime(dtCheck)
	if !ok {
		return true
	}
	dayKeys := []string{"sun", "mon", "tue", "wed", "thu", "fri", "sat"}
	key := dayKeys[int(t.Weekday())]
	if !jsonBool(dt[key]) {
		return false
	}

	fromStr := fmt.Sprintf("%v", dt[key+"_from"])
	toStr := fmt.Sprintf("%v", dt[key+"_to"])
	fromMin, ok1 := parseHHMM(fromStr)
	toMin, ok2 := parseHHMM(toStr)
	if !ok1 || !ok2 {
		return true
	}
	curMin := t.Hour()*60 + t.Minute()
	if fromMin > toMin {
		toMin += 24 * 60
		if curMin < fromMin {
			curMin += 24 * 60
		}
	}
	return curMin > fromMin && curMin < toMin
}

func (e *EventEngine) checkEventRouteTrigger(ctx context.Context, ed UserEventRow, ud EventUserRow, loc EventLoc) (UserEventRow, bool) {
	if ed.RouteTrigger == "" || ed.RouteTrigger == "off" {
		return ed, true
	}
	routes := e.loadRoutes(ctx, ed.UserID, ed.Routes)
	unitDist := ParseUserDistanceUnit(ud.Units)

	if ed.RouteTrigger == "in" {
		for _, r := range routes {
			dist := ConvDistanceUnits(IsPointOnLine(r.RoutePoints, loc.Lat, loc.Lng), "km", unitDist)
			if dist <= r.RouteDeviation {
				ed.RouteName = r.RouteName
				return ed, true
			}
		}
		return ed, false
	}
	if ed.RouteTrigger == "out" {
		for _, r := range routes {
			dist := ConvDistanceUnits(IsPointOnLine(r.RoutePoints, loc.Lat, loc.Lng), "km", unitDist)
			if dist <= r.RouteDeviation {
				return ed, false
			}
		}
		return ed, true
	}
	return ed, false
}

func (e *EventEngine) checkEventZoneTrigger(ctx context.Context, ed UserEventRow, ud EventUserRow, loc EventLoc) (UserEventRow, bool) {
	if ed.ZoneTrigger == "" || ed.ZoneTrigger == "off" {
		return ed, true
	}
	zones := e.loadZones(ctx, ed.UserID, ed.Zones)

	if ed.ZoneTrigger == "in" {
		for _, z := range zones {
			if IsPointInPolygon(z.ZoneVertices, loc.Lat, loc.Lng) {
				ed.ZoneName = z.ZoneName
				return ed, true
			}
		}
		return ed, false
	}
	if ed.ZoneTrigger == "out" {
		for _, z := range zones {
			if IsPointInPolygon(z.ZoneVertices, loc.Lat, loc.Lng) {
				return ed, false
			}
		}
		return ed, true
	}
	return ed, false
}

func (e *EventEngine) getEventUser(ctx context.Context, userID int) (EventUserRow, bool) {
	var u EventUserRow
	var username, email, lang, units, tz, dst, dstStart, dstEnd sql.NullString
	var pushID, smsGW, smsGWType, smsGWURL, smsGWIdn, smsGWServer sql.NullString
	q := `SELECT id, username, email, language, units, timezone, dst, dst_start, dst_end,
	             push_notify_identifier, sms_gateway, sms_gateway_type, sms_gateway_url,
	             sms_gateway_identifier, sms_gateway_server
	      FROM gs_users WHERE id=? LIMIT 1`
	if err := e.db.QueryRowContext(ctx, q, userID).Scan(
		&u.ID, &username, &email, &lang, &units, &tz, &dst, &dstStart, &dstEnd,
		&pushID, &smsGW, &smsGWType, &smsGWURL, &smsGWIdn, &smsGWServer,
	); err != nil {
		return u, false
	}
	u.Username = username.String
	u.Email = email.String
	u.Language = lang.String
	u.Units = units.String
	u.Timezone = tz.String
	u.DST = dst.String
	u.DSTStart = dstStart.String
	u.DSTEnd = dstEnd.String
	u.PushNotifyIdentifier = pushID.String
	u.SMSGateway = smsGW.String
	u.SMSGatewayType = smsGWType.String
	u.SMSGatewayURL = smsGWURL.String
	u.SMSGatewayIdentifier = smsGWIdn.String
	u.SMSGatewayServer = smsGWServer.String
	return u, true
}

func (e *EventEngine) getUserEventsForIMEI(ctx context.Context, userID int, imei string) []UserEventRow {
	q := `SELECT event_id, user_id, type, name, active,
	             duration_from_last_event, duration_from_last_event_minutes,
	             week_days, day_time, imei, checked_value,
	             route_trigger, zone_trigger, routes, zones,
	             notify_system, notify_push, notify_email, notify_email_address,
	             notify_sms, notify_sms_number, email_template_id, sms_template_id,
	             notify_arrow, notify_arrow_color, notify_ohc, notify_ohc_color,
	             webhook_send, webhook_url, cmd_send, cmd_gateway, cmd_type, cmd_string
	      FROM gs_user_events
	      WHERE user_id=? AND UPPER(imei) LIKE ?`
	rows, err := e.db.QueryContext(ctx, q, userID, "%"+strings.ToUpper(imei)+"%")
	if err != nil {
		return nil
	}
	defer rows.Close()

	var list []UserEventRow
	for rows.Next() {
		if ed, ok := scanUserEventRow(rows); ok {
			list = append(list, ed)
		}
	}
	return list
}

func scanUserEventRow(rows *sql.Rows) (UserEventRow, bool) {
	var ed UserEventRow
	var evType, name, active, durFlag, weekDays, dayTime, imei, checkedVal sql.NullString
	var routeTrig, zoneTrig, routes, zones sql.NullString
	var notifySys, notifyPush, notifyEmail, notifyEmailAddr, notifySMS, notifySMSNum sql.NullString
	var notifyArrow, notifyArrowColor, notifyOHC, notifyOHCColor sql.NullString
	var webhookSend, webhookURL, cmdSend, cmdGW, cmdType, cmdStr sql.NullString
	var durMins, emailTplID, smsTplID sql.NullInt64

	if err := rows.Scan(
		&ed.EventID, &ed.UserID, &evType, &name, &active,
		&durFlag, &durMins,
		&weekDays, &dayTime, &imei, &checkedVal,
		&routeTrig, &zoneTrig, &routes, &zones,
		&notifySys, &notifyPush, &notifyEmail, &notifyEmailAddr,
		&notifySMS, &notifySMSNum, &emailTplID, &smsTplID,
		&notifyArrow, &notifyArrowColor, &notifyOHC, &notifyOHCColor,
		&webhookSend, &webhookURL, &cmdSend, &cmdGW, &cmdType, &cmdStr,
	); err != nil {
		return ed, false
	}

	ed.Type = evType.String
	ed.Name = name.String
	ed.Active = active.String
	ed.DurationFromLastEvent = durFlag.String
	ed.DurationFromLastEventMinutes = int(durMins.Int64)
	ed.WeekDays = weekDays.String
	ed.DayTime = dayTime.String
	ed.IMEI = imei.String
	ed.CheckedValue = checkedVal.String
	ed.RouteTrigger = routeTrig.String
	ed.ZoneTrigger = zoneTrig.String
	ed.Routes = routes.String
	ed.Zones = zones.String
	ed.NotifySystem = notifySys.String
	ed.NotifyPush = notifyPush.String
	ed.NotifyEmail = notifyEmail.String
	ed.NotifyEmailAddress = notifyEmailAddr.String
	ed.NotifySMS = notifySMS.String
	ed.NotifySMSNumber = notifySMSNum.String
	ed.EmailTemplateID = int(emailTplID.Int64)
	ed.SMSTemplateID = int(smsTplID.Int64)
	ed.NotifyArrow = notifyArrow.String
	ed.NotifyArrowColor = notifyArrowColor.String
	ed.NotifyOHC = notifyOHC.String
	ed.NotifyOHCColor = notifyOHCColor.String
	ed.WebhookSend = webhookSend.String
	ed.WebhookURL = webhookURL.String
	ed.CMDSend = cmdSend.String
	ed.CMDGateway = cmdGW.String
	ed.CMDType = cmdType.String
	ed.CMDString = cmdStr.String
	return ed, true
}

func parseIntIDList(csv string) []string {
	var ids []string
	for _, part := range strings.Split(csv, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		if _, err := strconv.Atoi(p); err == nil {
			ids = append(ids, p)
		}
	}
	return ids
}

func jsonBool(v interface{}) bool {
	switch tv := v.(type) {
	case bool:
		return tv
	case string:
		return strings.EqualFold(strings.TrimSpace(tv), "true") || tv == "1"
	case float64:
		return tv != 0
	}
	return false
}

func parseHHMM(s string) (int, bool) {
	parts := strings.Split(strings.TrimSpace(s), ":")
	if len(parts) < 2 {
		return 0, false
	}
	h, err1 := strconv.Atoi(parts[0])
	m, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil {
		return 0, false
	}
	return h*60 + m, true
}
