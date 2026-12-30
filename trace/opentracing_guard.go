// Copyright 2026 TiKV Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package trace

import (
	"sync/atomic"
	"testing"

	"github.com/opentracing/opentracing-go"
)

var (
	activeOpenTracingSpans   atomic.Int64
	openTracingConfigEnabled atomic.Bool
)

// IncActiveOpenTracingSpans increments the active OpenTracing span counter.
func IncActiveOpenTracingSpans() {
	activeOpenTracingSpans.Add(1)
}

// DecActiveOpenTracingSpans decrements the active OpenTracing span counter.
func DecActiveOpenTracingSpans() {
	activeOpenTracingSpans.Add(-1)
}

// SetOpenTracingConfigEnabled records whether client-go OpenTracing is enabled in global config.
func SetOpenTracingConfigEnabled(enabled bool) {
	openTracingConfigEnabled.Store(enabled)
}

func isNonNoopGlobalTracer() bool {
	if !opentracing.IsGlobalTracerRegistered() {
		return false
	}
	switch opentracing.GlobalTracer().(type) {
	case opentracing.NoopTracer, *opentracing.NoopTracer:
		return false
	default:
		return true
	}
}

// MayHaveOpenTracingSpan reports whether an OpenTracing span could exist in context.
func MayHaveOpenTracingSpan() bool {
	return activeOpenTracingSpans.Load() > 0 ||
		openTracingConfigEnabled.Load() ||
		isNonNoopGlobalTracer() ||
		testing.Testing()
}
