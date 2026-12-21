// Package api embeds the OpenAPI document.
package api

import _ "embed"

//go:embed openapi.yaml
var Document []byte
