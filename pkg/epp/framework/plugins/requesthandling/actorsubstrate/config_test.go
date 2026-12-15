/*
Copyright 2026 The llm-d Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package actorsubstrate

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestConfigParserDeclaresAccountingPluginDependency(t *testing.T) {
	parsed, err := ConfigParser(json.NewDecoder(strings.NewReader(`{"accountingPlugin":"thunder"}`)), nil)
	if err != nil {
		t.Fatalf("ConfigParser: %v", err)
	}
	if got := parsed.(*Config).AccountingPlugin; got != "thunder" {
		t.Fatalf("AccountingPlugin = %q, want thunder", got)
	}

	field, ok := reflect.TypeOf(Config{}).FieldByName("AccountingPlugin")
	if !ok {
		t.Fatal("Config.AccountingPlugin field is missing")
	}
	if _, ok := field.Tag.Lookup("pluginRef"); !ok {
		t.Fatal("Config.AccountingPlugin must carry pluginRef so the loader orders its dependency")
	}
}

func TestConfigParserRejectsUnknownFields(t *testing.T) {
	decoder := json.NewDecoder(strings.NewReader(`{"accountingPlugin":"thunder","unknown":true}`))
	decoder.DisallowUnknownFields()
	if _, err := ConfigParser(decoder, nil); err == nil {
		t.Fatal("ConfigParser accepted an unknown field")
	}
}
