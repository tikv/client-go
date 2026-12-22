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
	"testing"

	"github.com/opentracing/opentracing-go"
	"github.com/stretchr/testify/require"
)

type stubCustomTracer struct {
	opentracing.NoopTracer
}

func TestIsNonNoopGlobalTracer(t *testing.T) {
	prevRegistered := opentracing.IsGlobalTracerRegistered()
	prevTracer := opentracing.GlobalTracer()
	defer func() {
		if prevRegistered {
			opentracing.SetGlobalTracer(prevTracer)
		}
	}()

	// Registering value NoopTracer must not enable the hot path.
	opentracing.SetGlobalTracer(opentracing.NoopTracer{})
	require.False(t, isNonNoopGlobalTracer())

	// Registering pointer *NoopTracer (returned by jaeger-client-go when Disabled: true)
	// must also be treated as disabled.
	opentracing.SetGlobalTracer(&opentracing.NoopTracer{})
	require.False(t, isNonNoopGlobalTracer())

	// Registering any custom/real tracer enables the hot path.
	opentracing.SetGlobalTracer(stubCustomTracer{})
	require.True(t, isNonNoopGlobalTracer())
}
