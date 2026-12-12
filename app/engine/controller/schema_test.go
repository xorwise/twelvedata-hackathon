package controller

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestOpenAPIContract(test *testing.T) {
	api, _ := testAPI(test)
	router := api.Router()
	public := client{handler: router}
	body := public.do(test, "GET", "/openapi.json", "", 200)
	if body != string(openAPI) {
		test.Fatal("the router did not serve the embedded contract")
	}
	var contract struct {
		OpenAPI  string
		Paths    map[string]map[string]json.RawMessage
		Security []map[string][]string
	}
	if err := json.Unmarshal([]byte(body), &contract); err != nil {
		test.Fatal(err)
	}
	if !strings.HasPrefix(contract.OpenAPI, "3.1.") || len(contract.Security) != 0 {
		test.Fatalf("expected a public OpenAPI 3.1 contract, got %q", contract.OpenAPI)
	}
	document := decode[map[string]any](test, body)
	checkReferences(test, document, document)

	type media struct {
		Example  json.RawMessage
		Examples map[string]struct{ Value json.RawMessage }
	}
	type operation struct {
		OperationID string
		Responses   map[string]json.RawMessage
		Security    []map[string][]string
		RequestBody struct{ Content map[string]media }
	}
	requests := make(map[string]media)
	paths := strings.NewReplacer(":user", "{user_id}", ":id", "{rule_id}")
	for _, route := range router.Routes() {
		if route.Path == "/" || strings.HasPrefix(route.Path, "/static/") {
			continue
		}
		path := paths.Replace(route.Path)
		raw := contract.Paths[path][strings.ToLower(route.Method)]
		if raw == nil {
			test.Fatalf("missing operation: %s %s", route.Method, path)
		}
		op := decode[operation](test, string(raw))
		if _, duplicate := requests[op.OperationID]; duplicate || op.OperationID == "" || len(op.Responses) == 0 {
			test.Fatalf("missing responses or invalid operation ID %q for %s %s", op.OperationID, route.Method, path)
		}
		if len(op.Security) != 0 || op.Responses["401"] != nil {
			test.Fatalf("unexpected authentication on %s", path)
		}
		requests[op.OperationID] = op.RequestBody.Content["application/json"]
	}

	id := public.create(test, string(requests["createRule"].Examples["evaluation"].Value))
	for _, name := range []string{"stream", "daily", "news"} {
		public.create(test, string(requests["createRule"].Examples[name].Value))
	}
	if got := public.do(test, "POST", "/eval/ticks", string(requests["submitEvalTicks"].Example), 200); got != `{"accepted":2}` {
		test.Fatal(got)
	}
	if got := api.Engine.Stats().Alerts; got != 1 {
		test.Fatalf("the example crossing must produce one alert, got %d", got)
	}
	path := rulesPath + "/" + id + "/compare"
	comparison := public.do(test, "POST", path, string(requests["compareRule"].Example), 200)
	if !strings.Contains(comparison, `"actual":{"match":true,"fired":true}`) || api.Engine.Stats().Alerts != 1 {
		test.Fatal("comparison missing the original crossing or modified the inbox")
	}
	public.do(test, "POST", path, `{"observed":"invalid"}`, 400)
	public.do(test, "POST", path, `{}`, 400)
	public.do(test, "POST", "/replay", string(requests["replayRule"].Example), 200)
}

func checkReferences(test *testing.T, document map[string]any, node any) {
	switch value := node.(type) {
	case []any:
		for _, child := range value {
			checkReferences(test, document, child)
		}
	case map[string]any:
		for key, child := range value {
			if key != "$ref" {
				checkReferences(test, document, child)
				continue
			}
			ref, _ := child.(string)
			path, local := strings.CutPrefix(ref, "#/")
			if !local {
				test.Fatalf("expected a self-contained schema, got %q", ref)
			}
			target := document
			for part := range strings.SplitSeq(path, "/") {
				target, _ = target[part].(map[string]any)
				if target == nil {
					test.Fatalf("unresolved reference: %s", ref)
				}
			}
		}
	}
}
