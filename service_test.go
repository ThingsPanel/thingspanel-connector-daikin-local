package main

import (
	"context"
	sdk "github.com/thingspanel/device-connector-sdk-go"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLocalHVAC(t *testing.T) {
	t.Setenv("DAIKIN_ALLOWED_IPS", "127.0.0.1")
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.RawQuery != "" {
			t.Error("unexpected request")
			w.WriteHeader(400)
			return
		}
		switch r.URL.Path {
		case "/aircon/get_control_info":
			w.Write([]byte("ret=OK,pow=0,mode=3,stemp=24.5"))
		case "/aircon/get_sensor_info":
			w.Write([]byte("ret=OK,htemp=23.0,otemp=--,hhum=0"))
		default:
			t.Error("unexpected path")
			w.WriteHeader(404)
		}
	}))
	defer s.Close()
	cfg := map[string]any{"base_url": s.URL, "unit_id": "test"}
	c, e := newServiceClient(cfg)
	if e != nil {
		t.Fatal(e)
	}
	r, e := c.devices(context.Background())
	if e != nil || len(r) != 1 {
		t.Fatal(r, e)
	}
	m := r[0].Value
	if m["power_on"] != false || m["target_temperature_c"] != 24.5 || m["indoor_temperature_c"] != 23.0 || m["indoor_humidity_pct"] != 0.0 {
		t.Fatalf("%v", m)
	}
	if _, ok := m["outdoor_temperature_c"]; ok {
		t.Fatal("missing value fabricated")
	}
	h := newHandler(sdk.ConnectorInfo{})
	d, e := h.ListDevices(context.Background(), sdk.DeviceListRequest{Voucher: `{"base_url":"` + s.URL + `","unit_id":"test"}`})
	if e != nil || d.Total != 1 {
		t.Fatal(d, e)
	}
}
func TestBadInput(t *testing.T) {
	t.Setenv("DAIKIN_ALLOWED_IPS", "127.0.0.1")
	for _, v := range []string{"ret=KO,pow=0", "ret=OK,pow=1,pow=0", "ret=OK,x"} {
		if _, e := parseKV([]byte(v)); e == nil {
			t.Fatalf("bad result %s", v)
		}
	}
	if _, e := newServiceClient(map[string]any{"base_url": "http://192.168.1.3", "unit_id": "test"}); e == nil {
		t.Fatal("unapproved device")
	}
}
