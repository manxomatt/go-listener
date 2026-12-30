package main

import (
	"encoding/json"
	"testing"
	"time"
)

func TestApply1024WeekRollover(t *testing.T) {
	now, _ := time.Parse(TimeFormat, "2026-11-11 10:00:00")
	// 1024 weeks before 2026-11-11 is 2007-03-28
	oldDt := "2007-03-28 08:30:00"
	fixed := Apply1024WeekRollover(oldDt, now)
	if fixed != "2026-11-11 08:30:00" {
		t.Fatalf("expected 2026-11-11 08:30:00, got %s", fixed)
	}
}

func TestGetLengthAndAngle(t *testing.T) {
	dist := GetLengthBetweenCoordinates(-6.200000, 106.816666, -6.201000, 106.816666)
	if dist <= 0.10 || dist >= 0.12 {
		t.Fatalf("expected ~0.111 km, got %f", dist)
	}

	angle := GetAngle(-6.200000, 106.816666, -6.190000, 106.816666)
	if angle != 0 {
		t.Fatalf("expected angle 0 (North), got %f", angle)
	}
}

func TestLocFilter(t *testing.T) {
	prev := ObjectRow{
		DtServer: "2026-11-11 10:00:00",
		Lat:      -6.200000,
		Lng:      106.816666,
		Speed:    0,
		Params:   map[string]interface{}{"acc": "0"},
	}
	cur := LocData{
		DtServer: "2026-11-11 10:00:20",
		Lat:      -6.200000,
		Lng:      106.816666,
		Speed:    0,
		Event:    "",
		Params:   map[string]interface{}{"acc": "0"},
	}
	if !LocFilter(cur, prev, true) {
		t.Fatalf("expected identical location within 120s to be filtered out")
	}

	// Drift < 10m within 30s
	curDrift := cur
	curDrift.Lat = -6.200020
	curDrift.Speed = 1
	if !LocFilter(curDrift, prev, true) {
		t.Fatalf("expected drift < 10m within 30s to be filtered out")
	}

	// Parameter changed -> should NOT filter
	curParamChanged := cur
	curParamChanged.Params = map[string]interface{}{"acc": "1"}
	if LocFilter(curParamChanged, prev, true) {
		t.Fatalf("expected param change to NOT be filtered out")
	}
}

func TestParamsToArrayAndSensorFormula(t *testing.T) {
	rawPipe := json.RawMessage(`"acc=1|adc1=12.5|"`)
	m := ParamsToArray(rawPipe)
	if m["acc"] != "1" || m["adc1"] != "12.5" {
		t.Fatalf("unexpected pipe parse: %#v", m)
	}

	sensor := ObjectSensor{
		Param:      "adc1",
		ResultType: "value",
		Formula:    "(x*2)+0.5",
		Units:      "V",
	}
	val := GetSensorValue(m, sensor)
	if val.Value != "25.50" {
		t.Fatalf("expected 25.50, got %s", val.Value)
	}
}

func TestAdjustObjectTime(t *testing.T) {
	adj := AdjustObjectTime("2026-11-11 01:00:00", "+ 7 hour")
	if adj != "2026-11-11 08:00:00" {
		t.Fatalf("expected 2026-11-11 08:00:00, got %s", adj)
	}
}

func TestProcessorTraceFilter(t *testing.T) {
	pNone := NewProcessor(nil, Config{})
	if pNone.shouldTrace("12345") {
		t.Fatalf("expected trace disabled when TRACE_IMEIS is empty")
	}

	pList := NewProcessor(nil, Config{TraceIMEIs: " 352093081234567 , abc123 "})
	if !pList.shouldTrace("352093081234567") || !pList.shouldTrace("ABC123") {
		t.Fatalf("expected listed IMEIs to be traced (case-insensitive)")
	}
	if pList.shouldTrace("999999") {
		t.Fatalf("expected unlisted IMEI not to be traced")
	}

	pAll := NewProcessor(nil, Config{TraceIMEIs: "*"})
	if !pAll.shouldTrace("anything") {
		t.Fatalf("expected wildcard '*' to trace all IMEIs")
	}
}
