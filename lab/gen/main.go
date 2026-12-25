// push <url> <pods> <minutes> <samples>: CPU profiles of a large Go service every 5 s per pod.  query <url> <parallel> <rounds> <timeout>: the panel that killed query-backend.
package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/google/pprof/profile"
)

func post(u string, body any, to time.Duration) (int, int, string) {
	b, _ := json.Marshal(body)
	c := http.Client{Timeout: to}
	r, err := c.Post(u, "application/json", bytes.NewReader(b))
	if err != nil {
		return 0, 0, err.Error()
	}
	defer r.Body.Close()
	d, _ := io.ReadAll(r.Body)
	return r.StatusCode, len(d), string(d[:min(len(d), 160)])
}

var pool [][]*profile.Location

// A real service repeats its stacks: every profile takes n of 4000 fixed stacks.
func stack(loc []*profile.Location) []*profile.Location {
	if pool == nil {
		for i := 0; i < 4000; i++ {
			var l []*profile.Location
			for d := 0; d < 40; d++ {
				l = append(l, loc[(rand.Intn(1+(i%200)*(40-d))+d*37)%len(loc)])
			}
			pool = append(pool, l)
		}
	}
	return pool[rand.Intn(len(pool))]
}

func prof(fn []*profile.Function, loc []*profile.Location, n int, t time.Time) string {
	p := &profile.Profile{SampleType: []*profile.ValueType{{Type: "samples", Unit: "count"}, {Type: "cpu", Unit: "nanoseconds"}}, PeriodType: &profile.ValueType{Type: "cpu", Unit: "nanoseconds"}, Period: 10000000,
		TimeNanos: t.UnixNano(), DurationNanos: 5e9, Function: fn, Location: loc}
	for i := 0; i < n; i++ {
		s := &profile.Sample{Value: []int64{1, 10000000}, Location: stack(loc)}
		p.Sample = append(p.Sample, s)
	}
	var b bytes.Buffer
	if err := p.Write(&b); err != nil {
		panic(err)
	}
	return base64.StdEncoding.EncodeToString(b.Bytes())
}

func main() {
	u := os.Args[2]
	n := func(i int) int { v, _ := strconv.Atoi(os.Args[i]); return v }
	if os.Args[1] == "push" {
		var fn []*profile.Function
		var loc []*profile.Location
		for i := 0; i < 8000; i++ {
			f := &profile.Function{ID: uint64(i + 1), Name: fmt.Sprintf("github.com/example/service/internal/module%d/pkg%d.(*Handler%d).ProcessRequestWithContext", i%50, i%400, i), Filename: fmt.Sprintf("/src/module%d/pkg%d/file%d.go", i%50, i%400, i)}
			fn = append(fn, f)
			loc = append(loc, &profile.Location{ID: uint64(i + 1), Address: uint64(4096 + i*16), Line: []profile.Line{{Function: f, Line: int64(i % 900)}}})
		}
		end := time.Now().Add(time.Duration(n(4)) * time.Minute)
		ok, bad := 0, 0
		for time.Now().Before(end) {
			t0 := time.Now()
			for p := 0; p < n(3); p++ {
				lb := []map[string]string{{"name": "__name__", "value": "process_cpu"}, {"name": "service_name", "value": "service-a"}, {"name": "pod", "value": fmt.Sprintf("service-a-%03d", p)}}
				c, _, m := post(u+"/push.v1.PusherService/Push", map[string]any{"series": []any{map[string]any{"labels": lb, "samples": []any{map[string]any{"rawProfile": prof(fn, loc, n(5), time.Now())}}}}}, 30*time.Second)
				if c == 200 {
					ok++
				} else if bad++; bad < 5 {
					fmt.Println("push", c, m)
				}
			}
			time.Sleep(5*time.Second - time.Since(t0))
		}
		fmt.Println("pushed", ok, "failed", bad)
		return
	}
	sel := `{pod=~"service-a-.*"}`
	if len(os.Args) > 6 {
		sel = os.Args[6]
	}
	from, till := time.Now().Add(-6*time.Hour).UnixMilli(), time.Now().UnixMilli()
	if len(os.Args) > 8 {
		from, till = int64(n(7))*1000, int64(n(8))*1000
	}
	par, rounds, to := n(3), n(4), time.Duration(n(5))*time.Second
	var mu sync.Mutex
	var lat []float64
	codes := map[string]int{}
	sizes := map[int]int{}
	var wg sync.WaitGroup
	for i := 0; i < par; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				s := time.Now()
				c, l, m := post(u+"/querier.v1.QuerierService/SelectMergeStacktraces", map[string]any{"profile_typeID": "process_cpu:cpu:nanoseconds:cpu:nanoseconds", "label_selector": sel, "start": from, "end": till, "maxNodes": 16384}, to)
				k := strconv.Itoa(c)
				if c != 200 {
					k += " " + m[:min(len(m), 90)]
				}
				mu.Lock()
				lat = append(lat, time.Since(s).Seconds())
				codes[k]++
				sizes[l/100000]++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	sort.Float64s(lat)
	fmt.Printf("  parallel=%d n=%d p50=%.1f max=%.1f %v size100k=%v\n", par, len(lat), lat[len(lat)/2], lat[len(lat)-1], codes, sizes)
}
