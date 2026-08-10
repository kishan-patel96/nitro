package main

import (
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

			if len(message.Topics) != 1 || len(message.Addresses) != 1 || len(message.Datas) != 1 ||
				len(message.TxHashes) != 1 || len(message.Removed) != 1 || len(message.AllTopics) != 1 {
				t.Fatalf("parallel row lengths = topics:%d addresses:%d datas:%d txs:%d removed:%d allTopics:%d",
					len(message.Topics), len(message.Addresses), len(message.Datas), len(message.TxHashes),
					len(message.Removed), len(message.AllTopics))
			}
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
