package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"

	"github.com/prometheus/prometheus/promql/parser"
)

type exprInput struct {
	Index int    `json:"index"`
	Expr  string `json:"expr"`
}

type parseRequest struct {
	Exprs []exprInput `json:"exprs"`
}

type parseResult struct {
	Index  int      `json:"index"`
	Metrics []string `json:"metrics"`
	Error  string   `json:"error,omitempty"`
}

type parseResponse struct {
	Results []parseResult `json:"results"`
}

func collectMetrics(expr parser.Expr) []string {
	metrics := map[string]struct{}{}
	parser.Inspect(expr, func(node parser.Node, _ []parser.Node) error {
		vs, ok := node.(*parser.VectorSelector)
		if !ok {
			return nil
		}
		if vs.Name == "" {
			return nil
		}
		metrics[vs.Name] = struct{}{}
		return nil
	})
	out := make([]string, 0, len(metrics))
	for m := range metrics {
		out = append(out, m)
	}
	sort.Strings(out)
	return out
}

func main() {
	var req parseRequest
	decoder := json.NewDecoder(os.Stdin)
	if err := decoder.Decode(&req); err != nil {
		fmt.Fprintf(os.Stderr, "failed to decode request: %v\n", err)
		os.Exit(2)
	}

	resp := parseResponse{Results: make([]parseResult, 0, len(req.Exprs))}
	for _, item := range req.Exprs {
		parsed, err := parser.ParseExpr(item.Expr)
		if err != nil {
			resp.Results = append(resp.Results, parseResult{
				Index: item.Index,
				Error: err.Error(),
			})
			continue
		}
		resp.Results = append(resp.Results, parseResult{
			Index:  item.Index,
			Metrics: collectMetrics(parsed),
		})
	}

	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(resp); err != nil {
		fmt.Fprintf(os.Stderr, "failed to encode response: %v\n", err)
		os.Exit(2)
	}
}
