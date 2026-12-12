package twelvedata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
)

type Candle struct {
	Date                   string
	Open, High, Low, Close float64
	Volume                 float64
}

// Point is one value of an indicator series.
type Point struct {
	Date  string
	Value float64
}

// IndicatorSpec names an indicator call; Output picks the series of a multi-output indicator such as macd or bbands.
type IndicatorSpec struct {
	Name     string
	Interval string
	Output   string
	Params   map[string]float64
	Text     map[string]string
}

// TimeSeries returns the latest outputsize candles, oldest first. The result is shared with the cache: do not modify it.
func (c *Client) TimeSeries(ctx context.Context, symbol, interval string, outputsize int) ([]Candle, error) {
	key := "ts|" + symbol + "|" + interval + "|" + strconv.Itoa(outputsize) + "|" + c.day()
	v, err := c.cache.do(ctx, key, c.ttl, func() (any, error) {
		q := url.Values{"symbol": {symbol}, "interval": {interval}, "outputsize": {strconv.Itoa(outputsize)}}
		body, err := c.get(ctx, "time_series", q)
		if err != nil {
			return nil, err
		}
		var doc struct {
			Values []struct {
				Datetime string          `json:"datetime"`
				Open     json.RawMessage `json:"open"`
				High     json.RawMessage `json:"high"`
				Low      json.RawMessage `json:"low"`
				Close    json.RawMessage `json:"close"`
				Volume   json.RawMessage `json:"volume"`
			} `json:"values"`
		}
		if err := json.Unmarshal(body, &doc); err != nil {
			return nil, fmt.Errorf("twelvedata: time_series %s: %w", symbol, err)
		}
		out := make([]Candle, 0, len(doc.Values))
		for _, r := range doc.Values {
			cl, ok := parseNum(r.Close)
			if !ok {
				continue
			}
			cd := Candle{Date: r.Datetime, Close: cl}
			cd.Open, _ = parseNum(r.Open)
			cd.High, _ = parseNum(r.High)
			cd.Low, _ = parseNum(r.Low)
			cd.Volume, _ = parseNum(r.Volume)
			out = append(out, cd)
		}
		sort.SliceStable(out, func(i, j int) bool { return out[i].Date < out[j].Date })
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	return v.([]Candle), nil
}

// Indicator returns the latest outputsize values of the selected output, oldest first. The result is shared with the cache: do not modify it.
func (c *Client) Indicator(ctx context.Context, symbol string, spec IndicatorSpec, outputsize int) ([]Point, error) {
	q := url.Values{}
	for k, v := range spec.Params {
		q.Set(k, strconv.FormatFloat(v, 'f', -1, 64))
	}
	for k, v := range spec.Text {
		q.Set(k, v)
	}
	// Set last: rule parameters must not override the request itself.
	q.Set("symbol", symbol)
	q.Set("interval", spec.Interval)
	q.Set("outputsize", strconv.Itoa(outputsize))
	key := "ind|" + spec.Name + "|" + symbol + "|" + spec.Output + "|" + q.Encode() + "|" + c.day()
	v, err := c.cache.do(ctx, key, c.ttl, func() (any, error) {
		body, err := c.get(ctx, spec.Name, q)
		if err != nil {
			return nil, err
		}
		var doc struct {
			Values []map[string]json.RawMessage `json:"values"`
		}
		if err := json.Unmarshal(body, &doc); err != nil {
			return nil, fmt.Errorf("twelvedata: %s %s: %w", spec.Name, symbol, err)
		}
		out := make([]Point, 0, len(doc.Values))
		field := ""
		for _, row := range doc.Values {
			if field == "" {
				if field, err = outputField(spec, row); err != nil {
					return nil, err
				}
			}
			var date string
			if json.Unmarshal(row["datetime"], &date) != nil {
				continue
			}
			if val, ok := parseNum(row[field]); ok {
				out = append(out, Point{Date: date, Value: val})
			}
		}
		sort.SliceStable(out, func(i, j int) bool { return out[i].Date < out[j].Date })
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	return v.([]Point), nil
}

// outputField finds the column of a row that holds the wanted output: the explicit
// output, else the column named like the indicator, else the only column besides the date.
// OutputError means the rule names no output, or a wrong one, of a
// multi-output indicator: the request must be fixed, the API is fine.
type OutputError struct{ Msg string }

func (e *OutputError) Error() string { return e.Msg }

func outputs(row map[string]json.RawMessage) string {
	names := make([]string, 0, len(row))
	for k := range row {
		if k != "datetime" {
			names = append(names, k)
		}
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

func outputField(spec IndicatorSpec, row map[string]json.RawMessage) (string, error) {
	if spec.Output != "" {
		if _, ok := row[spec.Output]; ok {
			return spec.Output, nil
		}
		return "", &OutputError{fmt.Sprintf("%s has no output %q (outputs: %s)", spec.Name, spec.Output, outputs(row))}
	}
	if _, ok := row[spec.Name]; ok {
		return spec.Name, nil
	}
	only := ""
	for k := range row {
		if k == "datetime" {
			continue
		}
		if only != "" {
			return "", &OutputError{fmt.Sprintf("%s has several outputs; set \"output\" to one of: %s", spec.Name, outputs(row))}
		}
		only = k
	}
	if only == "" {
		return "", errors.New("twelvedata: " + spec.Name + " returned no values")
	}
	return only, nil
}

// Fundamental calls a fundamentals endpoint such as earnings or statistics and returns the decoded JSON.
// The result is shared with the cache: do not modify it.
func (c *Client) Fundamental(ctx context.Context, endpoint, symbol string) (any, error) {
	key := "fund|" + endpoint + "|" + symbol + "|" + c.day()
	return c.cache.do(ctx, key, c.fundTTL, func() (any, error) {
		body, err := c.get(ctx, endpoint, url.Values{"symbol": {symbol}})
		if err != nil {
			return nil, err
		}
		var doc any
		if err := json.Unmarshal(body, &doc); err != nil {
			return nil, fmt.Errorf("twelvedata: %s %s: %w", endpoint, symbol, err)
		}
		return doc, nil
	})
}
