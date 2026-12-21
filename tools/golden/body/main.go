// Command body decodes request bodies of the OFREP evaluation routes as semaphore does
// (`helper.DecodeJSON`: jsonkit.Unmarshal into `{ "context": map[string]any }`) and prints one row for each: the body as
// hex, and the context it gives (JSON), or "error".
// Usage: go run main.go > request_body_rows.json
package main

import (
	"encoding/hex"
	"encoding/json"
	"os"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

type request struct {
	Context map[string]any `json:"context"`
}

type row struct {
	Body    string `json:"body"`
	Context any    `json:"context"`
	Error   bool   `json:"error"`
}

var bodies = []string{
	"{\"context\":{\"a\":1}}",
	"{\"Context\":{\"a\":1}}",
	"{\"CONTEXT\":{\"a\":1}}",
	"{\"cOnTeXt\":{\"a\":1}}",
	"{\"con-text\":{\"a\":1}}",
	"{\"CON_TEXT\":{\"a\":1}}",
	"{\"-context-\":{\"a\":1}}",
	"{\"context \":{\"a\":1}}",
	"{\"contéxt\":{\"a\":1}}",
	"{\"ctx\":{\"a\":1}}",
	"{\"cont\u0065xt\":{\"a\":1}}",
	"{\"context\":{\"a\":1},\"context\":{\"b\":2}}",
	"{\"context\":{\"a\":1},\"context\":{\"a\":2}}",
	"{\"context\":{\"a\":{\"x\":1}},\"context\":{\"a\":{\"y\":2}}}",
	"{\"context\":{\"a\":{\"x\":1},\"a\":{\"y\":2}}}",
	"{\"context\":{\"a\":[1],\"a\":[2]}}",
	"{\"context\":{\"a\":{\"x\":1}},\"context\":{\"a\":5}}",
	"{\"context\":{\"a\":1},\"context\":null}",
	"{\"context\":{\"a\":1},\"context\":[]}",
	"{\"context\":{\"a\":1},\"Context\":{\"b\":2}}",
	"{\"Context\":{\"b\":2},\"context\":{\"a\":1}}",
	"{\"CONTEXT\":{\"b\":2},\"Context\":{\"a\":1}}",
	"{\"context\":{\"a\":1},\"context\":\"x\"}",
	"{\"context\":null,\"context\":{\"a\":1}}",
	"{\"context\":{\"a\":1}",
	"[{\"context\":{\"a\":1}}]",
	"[]",
	"null",
	"\"x\"",
	"1",
	"{}",
	"  ",
	"",
	"{\"context\":{\"A\":1,\"a\":2}}",
	"{\"context\":{\"a\":1,\"a\":2}}",
	"{\"context\":{\"a\":\"\xff\"}}",
	"{\"context\":{\"a\xff\":\"x\"}}",
	"{\"context\":{\"a\xff\":\"x\",\"a\xfe\":{\"y\":1}}}",
	"{\"context\":{\"a\":\"\xe2\x82\"}}",
	"{\"context\":{\"a\":\"\xe2\x82x\"}}",
	"{\"context\":{\"a\":\"\xed\xa0\x80\"}}",
	"{\"context\":{\"a\":\"\xf0\x9f\x98\"}}",
	"{\"c\xffntext\":{\"a\":\"x\"}}",
	"\xff{\"context\":{\"a\":\"x\"}}",
	"{\"context\":{\"a\":\"x\"}}\xff",
	"{\"context\":{\"a\":\"\\ud800\"}}",
	"{\"context\":{\"a\":\"\\ud800\\u0041\"}}",
	"{\"context\":{\"a\":\"\\udc00\"}}",
	"{\"context\":{\"a\":\"\\ud83d\\ude00\"}}",
	"{\"context\":{\"a\":\"\\ud800\\ud800\"}}",
	"{\"context\":{\"a\":\"\\ud800\\ud83d\\ude00\"}}",
	"{\"context\":{\"\\ud800\":\"x\"}}",
	"{\"context\":{\"a\":\"\\\\ud800\"}}",
	"{\"context\":{\"a\":\"\\ud80\"}}",
	"{\"context\":{\"a\":\"\\u00zz\"}}",
	"{\"context\":{\"a\":\"\\ud800\"},\"context\":{\"a\":\"\\udc00\"}}",
	"{\"x\":1,\"context\":{\"a\":1},\"y\":[1,{\"z\":2}]}",
	"{\"context\":{\"a\":{\"x\":{\"p\":1}},\"a\":{\"x\":{\"q\":2}}}}",
	"{\"context\":{\"a\":[{\"x\":1}],\"a\":[{\"y\":1}]}}",
	"{\"context\":{\"a\":{\"x\":1},\"a\":null,\"a\":{\"y\":1}}}",
	"{\"context\":{\"a\":[{\"x\":1,\"x\":2}]}}",
	"{\"context\":{\"a\":[1,\"b\",null,true,1.5]}}",
	"{\"context\":{\"k\":null,\"k\":null}}",
	"{\"context\":{\"k\":null,\"k\":true}}",
	"{\"context\":{\"k\":null,\"k\":7}}",
	"{\"context\":{\"k\":null,\"k\":\"s\"}}",
	"{\"context\":{\"k\":null,\"k\":[1]}}",
	"{\"context\":{\"k\":null,\"k\":{\"y\":2}}}",
	"{\"context\":{\"k\":null,\"k\":{}}}",
	"{\"context\":{\"k\":true,\"k\":null}}",
	"{\"context\":{\"k\":true,\"k\":true}}",
	"{\"context\":{\"k\":true,\"k\":7}}",
	"{\"context\":{\"k\":true,\"k\":\"s\"}}",
	"{\"context\":{\"k\":true,\"k\":[1]}}",
	"{\"context\":{\"k\":true,\"k\":{\"y\":2}}}",
	"{\"context\":{\"k\":true,\"k\":{}}}",
	"{\"context\":{\"k\":7,\"k\":null}}",
	"{\"context\":{\"k\":7,\"k\":true}}",
	"{\"context\":{\"k\":7,\"k\":7}}",
	"{\"context\":{\"k\":7,\"k\":\"s\"}}",
	"{\"context\":{\"k\":7,\"k\":[1]}}",
	"{\"context\":{\"k\":7,\"k\":{\"y\":2}}}",
	"{\"context\":{\"k\":7,\"k\":{}}}",
	"{\"context\":{\"k\":\"s\",\"k\":null}}",
	"{\"context\":{\"k\":\"s\",\"k\":true}}",
	"{\"context\":{\"k\":\"s\",\"k\":7}}",
	"{\"context\":{\"k\":\"s\",\"k\":\"s\"}}",
	"{\"context\":{\"k\":\"s\",\"k\":[1]}}",
	"{\"context\":{\"k\":\"s\",\"k\":{\"y\":2}}}",
	"{\"context\":{\"k\":\"s\",\"k\":{}}}",
	"{\"context\":{\"k\":[1],\"k\":null}}",
	"{\"context\":{\"k\":[1],\"k\":true}}",
	"{\"context\":{\"k\":[1],\"k\":7}}",
	"{\"context\":{\"k\":[1],\"k\":\"s\"}}",
	"{\"context\":{\"k\":[1],\"k\":[1]}}",
	"{\"context\":{\"k\":[1],\"k\":{\"y\":2}}}",
	"{\"context\":{\"k\":[1],\"k\":{}}}",
	"{\"context\":{\"k\":{\"x\":1},\"k\":null}}",
	"{\"context\":{\"k\":{\"x\":1},\"k\":true}}",
	"{\"context\":{\"k\":{\"x\":1},\"k\":7}}",
	"{\"context\":{\"k\":{\"x\":1},\"k\":\"s\"}}",
	"{\"context\":{\"k\":{\"x\":1},\"k\":[1]}}",
	"{\"context\":{\"k\":{\"x\":1},\"k\":{\"y\":2}}}",
	"{\"context\":{\"k\":{\"x\":1},\"k\":{}}}",
}

func main() {
	rows := make([]row, 0, len(bodies))
	for _, body := range bodies {
		var r request
		if err := jsonkit.Unmarshal([]byte(body), &r); err != nil {
			rows = append(rows, row{Body: hex.EncodeToString([]byte(body)), Error: true})
			continue
		}
		rows = append(rows, row{Body: hex.EncodeToString([]byte(body)), Context: r.Context})
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(rows); err != nil {
		panic(err)
	}
}
