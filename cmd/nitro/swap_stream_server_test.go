package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
)

func TestSolidlyV2SyncTopicSignature(t *testing.T) {
	want := crypto.Keccak256Hash([]byte("Sync(uint256,uint256)")).Hex()
	if solidlyV2SyncTopic != want {
		t.Fatalf("solidlyV2SyncTopic = %s, want %s", solidlyV2SyncTopic, want)
	}
}

func TestCurveStableNGMutationTopicSignatures(t *testing.T) {
	tests := []struct {
		name      string
		signature string
		topic     string
	}{
		{"TokenExchange", "TokenExchange(address,int128,uint256,int128,uint256)", curveStableNGTokenExchangeTopic},
		{"AddLiquidity", "AddLiquidity(address,uint256[],uint256[],uint256,uint256)", curveStableNGAddLiquidityTopic},
		{"RemoveLiquidity", "RemoveLiquidity(address,uint256[],uint256[],uint256)", curveStableNGRemoveLiquidityTopic},
		{"RemoveLiquidityOne", "RemoveLiquidityOne(address,int128,uint256,uint256,uint256)", curveStableNGRemoveLiquidityOneTopic},
		{"RemoveLiquidityImbalance", "RemoveLiquidityImbalance(address,uint256[],uint256[],uint256,uint256)", curveStableNGRemoveLiquidityImbalanceTopic},
		{"RampA", "RampA(uint256,uint256,uint256,uint256)", curveStableNGRampATopic},
		{"StopRampA", "StopRampA(uint256,uint256)", curveStableNGStopRampATopic},
		{"ApplyNewFee", "ApplyNewFee(uint256,uint256)", curveStableNGApplyNewFeeTopic},
	}

	if len(tests) != 8 {
		t.Fatalf("Curve StableSwap-NG mutation topic count = %d, want 8", len(tests))
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			want := strings.ToLower(crypto.Keccak256Hash([]byte(test.signature)).Hex())
			if test.topic != want {
				t.Fatalf("topic = %s, want %s", test.topic, want)
			}
			if !isCurveStableNGMutationTopic(test.topic) {
				t.Fatalf("topic %s is not recognized as a Curve StableSwap-NG mutation", test.topic)
			}
		})
	}

	other := crypto.Keccak256Hash([]byte("UnrelatedCurveEvent(uint256)")).Hex()
	if isCurveStableNGMutationTopic(other) {
		t.Fatalf("unrelated topic %s was recognized as Curve StableSwap-NG", other)
	}
}

func assertParallelSwapRows(t *testing.T, message swapStreamMessage, want int) {
	t.Helper()
	if len(message.Topics) != want || len(message.AllTopics) != want || len(message.TxHashes) != want ||
		len(message.Addresses) != want || len(message.Datas) != want || len(message.Removed) != want {
		t.Fatalf("parallel row lengths = topics:%d allTopics:%d txs:%d addresses:%d datas:%d removed:%d; want %d",
			len(message.Topics), len(message.AllTopics), len(message.TxHashes), len(message.Addresses),
			len(message.Datas), len(message.Removed), want)
	}
}

func TestExtractSwapLogDataCurveGuardOnly(t *testing.T) {
	pool := common.HexToAddress("0x8166541198cf5c95e36cf37b28e3a95b42903a8b")
	message := extractSwapLogData([]*types.Log{{
		Address: pool,
		Topics:  []common.Hash{common.HexToHash(curveStableNGTokenExchangeTopic)},
		Data:    common.FromHex("0x1234"),
		TxHash:  common.HexToHash("0x01"),
	}})

	assertParallelSwapRows(t, message, 0)
	if len(message.BlockedPoolIDs) != 1 || message.BlockedPoolIDs[0] != strings.ToLower(pool.Hex()) {
		t.Fatalf("blockedPoolIds = %v, want physical pool %s", message.BlockedPoolIDs, strings.ToLower(pool.Hex()))
	}
	payload, err := json.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil {
		t.Fatal(err)
	}
	if _, ok := fields["blockedPoolIds"]; !ok {
		t.Fatalf("guard-only JSON omitted blockedPoolIds: %s", payload)
	}
	for _, field := range []string{"topics", "allTopics", "txHashes", "addresses", "datas", "removed"} {
		if _, ok := fields[field]; ok {
			t.Fatalf("guard-only JSON unexpectedly contains %s: %s", field, payload)
		}
	}
}

func TestExtractSwapLogDataDedupesCurveGuards(t *testing.T) {
	pool := common.HexToAddress("0x8166541198cf5c95e36cf37b28e3a95b42903a8b")
	message := extractSwapLogData([]*types.Log{
		{Address: pool, Topics: []common.Hash{common.HexToHash(curveStableNGTokenExchangeTopic)}},
		{Address: pool, Topics: []common.Hash{common.HexToHash(curveStableNGAddLiquidityTopic)}},
		{Address: pool, Topics: []common.Hash{common.HexToHash(curveStableNGApplyNewFeeTopic)}},
	})

	assertParallelSwapRows(t, message, 0)
	if len(message.BlockedPoolIDs) != 1 || message.BlockedPoolIDs[0] != strings.ToLower(pool.Hex()) {
		t.Fatalf("deduped blockedPoolIds = %v, want [%s]", message.BlockedPoolIDs, strings.ToLower(pool.Hex()))
	}
}

func TestExtractSwapLogDataMixedCurveV3AndSolidlyRows(t *testing.T) {
	curvePool := common.HexToAddress("0x8166541198cf5c95e36cf37b28e3a95b42903a8b")
	v3Pool := common.HexToAddress("0x1111111111111111111111111111111111111111")
	solidlyPool := common.HexToAddress("0xea8cb16d47310d0f8c04a81ba1c6b000696ddbf9")
	v3Hash := common.HexToHash("0x02")
	solidlyHash := common.HexToHash("0x03")
	message := extractSwapLogData([]*types.Log{
		{
			Address: curvePool,
			Topics:  []common.Hash{common.HexToHash(curveStableNGRemoveLiquidityTopic)},
			Data:    common.FromHex("0xcafe"),
			TxHash:  common.HexToHash("0x01"),
		},
		{
			Address: v3Pool,
			Topics:  []common.Hash{common.HexToHash(uniswapV3SwapTopic)},
			Data:    common.FromHex("0x1234"),
			TxHash:  v3Hash,
		},
		{
			Address: solidlyPool,
			Topics:  []common.Hash{common.HexToHash(solidlyV2SyncTopic)},
			Data:    common.FromHex("0x5678"),
			TxHash:  solidlyHash,
		},
	})

	assertParallelSwapRows(t, message, 2)
	if len(message.BlockedPoolIDs) != 1 || message.BlockedPoolIDs[0] != strings.ToLower(curvePool.Hex()) {
		t.Fatalf("blockedPoolIds = %v, want Curve pool only", message.BlockedPoolIDs)
	}
	if message.Topics[0] != uniswapV3SwapTopic || message.Topics[1] != solidlyV2SyncTopic {
		t.Fatalf("modeled topics = %v, want V3 then Solidly", message.Topics)
	}
	if message.Addresses[0] != strings.ToLower(v3Pool.Hex()) || message.Addresses[1] != strings.ToLower(solidlyPool.Hex()) {
		t.Fatalf("modeled addresses = %v, want V3 and Solidly pools", message.Addresses)
	}
	if message.Datas[0] != "0x1234" || message.Datas[1] != "0x5678" ||
		message.TxHashes[0] != v3Hash.Hex() || message.TxHashes[1] != solidlyHash.Hex() {
		t.Fatalf("modeled rows lost alignment: datas=%v txHashes=%v", message.Datas, message.TxHashes)
	}
}

func TestSwapStreamMessageOmitsEmptyBlockedPoolIDs(t *testing.T) {
	messages := []swapStreamMessage{
		extractSwapLogData(nil),
		extractSwapLogData([]*types.Log{{
			Address: common.HexToAddress("0xea8cb16d47310d0f8c04a81ba1c6b000696ddbf9"),
			Topics:  []common.Hash{common.HexToHash(solidlyV2SyncTopic)},
		}}),
	}
	for _, message := range messages {
		payload, err := json.Marshal(message)
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(payload, &fields); err != nil {
			t.Fatal(err)
		}
		if _, ok := fields["blockedPoolIds"]; ok {
			t.Fatalf("empty blockedPoolIds was not omitted: %s", payload)
		}
	}
}

func TestExtractSwapLogDataV2SyncWidths(t *testing.T) {
	tests := []struct {
		name    string
		topic   string
		address common.Address
		data    string
	}{
		{
			name:    "uint112 remains supported",
			topic:   uniswapV2SyncTopic,
			address: common.HexToAddress("0x1111111111111111111111111111111111111111"),
			data:    "0x00000000000000000000000000000000000000000000000000000000000013880000000000000000000000000000000000000000000000000000000000001770",
		},
		{
			name:    "uint256 Ramses fixture",
			topic:   solidlyV2SyncTopic,
			address: common.HexToAddress("0xea8cb16d47310d0f8c04a81ba1c6b000696ddbf9"),
			data:    "0x00000000000000000000000000000000000000000000000003a006cc6267906b000000000000000000000000000000000000000000000000000000001cb16f3f",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			txHash := common.HexToHash("0xe8d835bae950ceea091309c2277f2e3009f378fc770abafbbc4f77fa2dfb6741")
			message := extractSwapLogData([]*types.Log{{
				Address: test.address,
				Topics:  []common.Hash{common.HexToHash(test.topic)},
				Data:    common.FromHex(test.data),
				TxHash:  txHash,
			}})

			assertParallelSwapRows(t, message, 1)
			if message.Topics[0] != test.topic || message.Addresses[0] != strings.ToLower(test.address.Hex()) ||
				message.Datas[0] != test.data || message.TxHashes[0] != txHash.Hex() || message.Removed[0] {
				t.Fatalf("extracted row = topic:%s address:%s data:%s tx:%s removed:%v",
					message.Topics[0], message.Addresses[0], message.Datas[0], message.TxHashes[0], message.Removed[0])
			}
			if message.AllTopics[0] != nil {
				t.Fatalf("V2 allTopics = %v, want nil", message.AllTopics[0])
			}
		})
	}
}
