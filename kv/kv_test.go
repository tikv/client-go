// Copyright 2025 TiKV Authors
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

package kv

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/util"
)

func TestGetOptions(t *testing.T) {
	cases := []struct {
		options []GetOption
		check   func(*GetOptions)
	}{
		{
			check: func(opt *GetOptions) {
				require.Equal(t, GetOptions{}, *opt)
			},
		},
		{
			options: []GetOption{WithReturnCommitTS()},
			check: func(opt *GetOptions) {
				require.True(t, opt.ReturnCommitTS())
			},
		},
		{
			options: BatchGetToGetOptions(nil),
			check: func(opt *GetOptions) {
				require.Equal(t, GetOptions{}, *opt)
			},
		},
		{
			options: BatchGetToGetOptions([]BatchGetOption{WithReturnCommitTS()}),
			check: func(opt *GetOptions) {
				require.True(t, opt.ReturnCommitTS())
			},
		},
	}

	for _, c := range cases {
		var opts GetOptions
		opts.Apply(c.options)
		c.check(&opts)
	}
}

func TestBatchGetOptions(t *testing.T) {
	cases := []struct {
		options []BatchGetOption
		check   func(*BatchGetOptions)
	}{
		{
			check: func(opt *BatchGetOptions) {
				require.Equal(t, BatchGetOptions{}, *opt)
			},
		},
		{
			options: []BatchGetOption{WithReturnCommitTS()},
			check: func(opt *BatchGetOptions) {
				require.True(t, opt.ReturnCommitTS())
			},
		},
	}

	for _, c := range cases {
		var opts BatchGetOptions
		opts.Apply(c.options)
		c.check(&opts)
	}
}

func TestValueEntry(t *testing.T) {
	require.True(t, ValueEntry{}.IsValueEmpty())
	require.True(t, NewValueEntry([]byte{}, 123).IsValueEmpty())
	require.True(t, NewValueEntry(nil, 123).IsValueEmpty())
	require.False(t, NewValueEntry([]byte{'x'}, 123).IsValueEmpty())
	require.False(t, NewValueEntry([]byte{'x'}, 0).IsValueEmpty())
}

func TestLockCtxReset(t *testing.T) {
	var zeroCtx LockCtx
	require.EqualValues(t, LockAlwaysWait, zeroCtx.LockWaitTime())

	var killed, expired uint32 = 1, 1
	now := time.Now()
	lctx := NewLockCtx(100, 500, now)
	lctx.Killed = &killed
	lctx.LockExpired = &expired
	lctx.Stats = &util.LockKeysDetails{TotalTime: time.Second}
	lctx.ResourceGroupTag = []byte("tag")
	lctx.MaxExecutionDeadline = now.Add(time.Second)
	lctx.MaxLockedWithConflictTS = 200
	lctx.ReturnValues = true
	lctx.CheckExistence = true
	lctx.LockOnlyIfExists = true
	lctx.InShareMode = true
	lctx.AllowSharedLockUpgrade = true
	lctx.InitReturnValues(8)
	lctx.Values["k"] = ReturnedValue{Value: []byte("v")}

	// Small Values map (cap <= 64) is cleared and reused.
	lctx.Reset(300, 1000, now.Add(time.Minute))
	require.EqualValues(t, 300, lctx.ForUpdateTS)
	require.EqualValues(t, 1000, lctx.LockWaitTime())
	require.Nil(t, lctx.Killed)
	require.Nil(t, lctx.LockExpired)
	require.Nil(t, lctx.Stats)
	require.Nil(t, lctx.ResourceGroupTag)
	require.True(t, lctx.MaxExecutionDeadline.IsZero())
	require.Zero(t, lctx.MaxLockedWithConflictTS)
	require.False(t, lctx.ReturnValues)
	require.False(t, lctx.CheckExistence)
	require.False(t, lctx.LockOnlyIfExists)
	require.False(t, lctx.InShareMode)
	require.False(t, lctx.AllowSharedLockUpgrade)
	require.Nil(t, lctx.Values)
	require.NotNil(t, lctx.reusableValues)
	require.Empty(t, lctx.reusableValues)

	// Oversized Values map (cap > 64 even with 0 entries) must be dropped on Reset.
	lctx.InitReturnValues(128)
	require.True(t, lctx.reusableValuesOversized)
	lctx.Reset(400, 1000, now)
	require.Nil(t, lctx.reusableValues)
	require.False(t, lctx.reusableValuesOversized)
}
