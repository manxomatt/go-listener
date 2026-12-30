package main

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// RawLocPayload represents one element in the JSON array sent by GPS-Server listener to listener.php
type RawLocPayload struct {
	Op          string          `json:"op"`
	IMEI        string          `json:"imei"`
	NetProtocol string          `json:"net_protocol"`
	Protocol    string          `json:"protocol"`
	IP          string          `json:"ip"`
	Port        FlexString      `json:"port"`
	DtServer    string          `json:"dt_server"`
	DtTracker   string          `json:"dt_tracker"`
	Lat         FlexFloat       `json:"lat"`
	Lng         FlexFloat       `json:"lng"`
	Altitude    FlexFloat       `json:"altitude"`
	Angle       FlexFloat       `json:"angle"`
	Speed       FlexFloat       `json:"speed"`
	LocValid    FlexInt         `json:"loc_valid"`
	Params      json.RawMessage `json:"params"`
	Event       string          `json:"event"`
	Img         string          `json:"img"`
}

// LocData holds the normalized location packet used throughout s_insert logic
type LocData struct {
	Op          string                 `json:"op"`
	IMEI        string                 `json:"imei"`
	NetProtocol string                 `json:"net_protocol"`
	Protocol    string                 `json:"protocol"`
	IP          string                 `json:"ip"`
	Port        string                 `json:"port"`
	DtServer    string                 `json:"dt_server"`
	DtTracker   string                 `json:"dt_tracker"`
	Lat         float64                `json:"lat"`
	Lng         float64                `json:"lng"`
	Altitude    float64                `json:"altitude"`
	Angle       float64                `json:"angle"`
	Speed       float64                `json:"speed"`
	LocValid    int                    `json:"loc_valid"`
	Params      map[string]interface{} `json:"params"`
	Event       string                 `json:"event"`
	Img         string                 `json:"img"`
}

// ObjectRow represents the previous known state of a device in gs_objects
type ObjectRow struct {
	IMEI            string                 `json:"imei"`
	Protocol        string                 `json:"protocol"`
	NetProtocol     string                 `json:"net_protocol"`
	IP              string                 `json:"ip"`
	Port            string                 `json:"port"`
	DtServer        string                 `json:"dt_server"`
	DtTracker       string                 `json:"dt_tracker"`
	Lat             float64                `json:"lat"`
	Lng             float64                `json:"lng"`
	Altitude        float64                `json:"altitude"`
	Angle           float64                `json:"angle"`
	Speed           float64                `json:"speed"`
	LocValid        int                    `json:"loc_valid"`
	Params          map[string]interface{} `json:"params"`
	TimeAdj         string                 `json:"time_adj"`
	DtLastStop      string                 `json:"dt_last_stop"`
	DtLastIdle      string                 `json:"dt_last_idle"`
	DtLastMove      string                 `json:"dt_last_move"`
	OdometerType    string                 `json:"odometer_type"`
	EngineHoursType string                 `json:"engine_hours_type"`
	Odometer        float64                `json:"odometer"`
	EngineHours     int64                  `json:"engine_hours"`
}

// ObjectSensor represents a row from gs_object_sensors
type ObjectSensor struct {
	SensorID    int
	IMEI        string
	Name        string
	Type        string
	Param       string
	DataList    string
	Popup       string
	ResultType  string
	Text1       string
	Text0       string
	Units       string
	Lv          float64
	Hv          float64
	AccIgnore   string
	Formula     string
	Calibration string
	Dictionary  string
}

// SensorResult holds calculated sensor value
type SensorResult struct {
	Value     string
	ValueNum  float64
	ValueFull string
}

// EventsBridgePayload is sent to listener_events.php when check_events is triggered
type EventsBridgePayload struct {
	Loc           LocData    `json:"loc"`
	LocPrev       *ObjectRow `json:"loc_prev,omitempty"`
	LocEvents     bool       `json:"loc_events"`
	ParamsEvents  bool       `json:"params_events"`
	ServiceEvents bool       `json:"service_events"`
}

// FlexFloat parses JSON numbers or numeric strings into float64
type FlexFloat float64

func (f *FlexFloat) UnmarshalJSON(b []byte) error {
	s := strings.TrimSpace(string(b))
	s = strings.Trim(s, `"`)
	if s == "" || s == "null" {
		*f = 0
		return nil
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		*f = 0
		return nil
	}
	*f = FlexFloat(v)
	return nil
}

// FlexInt parses JSON numbers or numeric strings into int
type FlexInt int

func (fi *FlexInt) UnmarshalJSON(b []byte) error {
	s := strings.TrimSpace(string(b))
	s = strings.Trim(s, `"`)
	if s == "" || s == "null" {
		*fi = 0
		return nil
	}
	if v, err := strconv.Atoi(s); err == nil {
		*fi = FlexInt(v)
		return nil
	}
	if vf, err := strconv.ParseFloat(s, 64); err == nil {
		*fi = FlexInt(int(vf))
		return nil
	}
	*fi = 0
	return nil
}

// FlexString parses JSON strings or numbers into string
type FlexString string

func (fs *FlexString) UnmarshalJSON(b []byte) error {
	s := strings.TrimSpace(string(b))
	if s == "null" {
		*fs = ""
		return nil
	}
	if strings.HasPrefix(s, `"`) && strings.HasSuffix(s, `"`) {
		var str string
		if err := json.Unmarshal(b, &str); err == nil {
			*fs = FlexString(str)
			return nil
		}
	}
	*fs = FlexString(fmt.Sprintf("%s", strings.Trim(s, `"`)))
	return nil
}
