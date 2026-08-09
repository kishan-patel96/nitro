// Copyright 2026, Offchain Labs, Inc.
// For license information, see https://github.com/OffchainLabs/nitro/blob/master/LICENSE.md

package gethexec

import (
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
)

func TestValidateReplayPostStateCalls(t *testing.T) {
	to := common.Address{1}
	tooMuchGas := hexutil.Uint64(maxIncomingMessagePostStateGas + 1)
	tests := []struct {
		name    string
		calls   []ReplayIncomingMessageStateCall
		wantErr string
	}{
		{
			name:  "valid",
			calls: []ReplayIncomingMessageStateCall{{To: &to, Data: []byte{1, 2, 3}}},
		},
		{
			name:    "missing destination",
			calls:   []ReplayIncomingMessageStateCall{{}},
			wantErr: ".to is required",
		},
		{
			name:    "gas bounded",
			calls:   []ReplayIncomingMessageStateCall{{To: &to, Gas: &tooMuchGas}},
			wantErr: ".gas exceeds",
		},
		{
			name: "call count bounded",
			calls: func() []ReplayIncomingMessageStateCall {
				calls := make([]ReplayIncomingMessageStateCall, maxIncomingMessagePostStateCalls+1)
				for i := range calls {
					calls[i].To = &to
				}
				return calls
			}(),
			wantErr: "too many postStateCalls",
		},
		{
			name: "total calldata bounded",
			calls: []ReplayIncomingMessageStateCall{{
				To:   &to,
				Data: make([]byte, maxIncomingMessagePostStateData+1),
			}},
			wantErr: "postStateCalls data exceeds",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateReplayPostStateCalls(test.calls)
			if test.wantErr == "" && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if test.wantErr != "" && (err == nil || !strings.Contains(err.Error(), test.wantErr)) {
				t.Fatalf("error = %v, want substring %q", err, test.wantErr)
			}
		})
	}
}

func TestIncomingMessageReplayConcurrencyIsBoundedAndNonblocking(t *testing.T) {
	api := &ArbDebugAPI{
		incomingMessageReplaySlots: make(chan struct{}, maxConcurrentIncomingMessageReplays),
	}
	for i := 0; i < maxConcurrentIncomingMessageReplays; i++ {
		if !api.acquireIncomingMessageReplay() {
			t.Fatalf("slot %d was unexpectedly unavailable", i)
		}
	}
	if api.acquireIncomingMessageReplay() {
		t.Fatal("acquired a replay slot above the configured concurrency bound")
	}
	api.releaseIncomingMessageReplay()
	if !api.acquireIncomingMessageReplay() {
		t.Fatal("released replay slot was not immediately reusable")
	}
}
