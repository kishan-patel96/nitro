// Copyright 2026, Offchain Labs, Inc.
// For license information, see https://github.com/OffchainLabs/nitro/blob/master/LICENSE.md

package arbtest

import (
	"bytes"
	"context"
	"math/big"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"

	"github.com/offchainlabs/nitro/execution/gethexec"
)

func TestReplayIncomingMessageV1MatchesCanonicalBlock(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	builder := NewNodeBuilder(ctx).DefaultConfig(t, false).DontParalellise()
	cleanup := builder.Build(t)
	defer cleanup()

	numberProbe := deployNumberProbe(t, ctx, builder.L2.Client, builder.L2Info)
	builder.L2Info.GenerateAccount("ReplayRecipient")
	tx, canonicalReceipt := builder.L2.TransferBalance(t, "Owner", "ReplayRecipient", big.NewInt(123), builder.L2Info)
	block, err := builder.L2.Client.BlockByHash(ctx, canonicalReceipt.BlockHash)
	Require(t, err)
	parent, err := builder.L2.Client.BlockByHash(ctx, block.ParentHash())
	Require(t, err)
	msgIdx, err := builder.L2.ExecNode.ExecEngine.BlockNumberToMessageIndex(block.NumberU64())
	Require(t, err)
	msg, err := builder.L2.ConsensusNode.TxStreamer.GetMessage(msgIdx)
	Require(t, err)

	// NUMBER on Nitro reads the L1 block context maintained by ArbOS, making this
	// read sensitive to the InternalTxStartBlock state that generic eth_call-style
	// transaction replay omits.
	canonicalCall, err := builder.L2.Client.CallContract(ctx, ethereum.CallMsg{
		To: &numberProbe,
	}, block.Number())
	Require(t, err)
	wantCall := append(
		common.LeftPadBytes(new(big.Int).SetUint64(msg.Message.Header.BlockNumber).Bytes(), 32),
		common.LeftPadBytes(common.Big1.Bytes(), 32)...,
	)
	if !bytes.Equal(canonicalCall, wantCall) {
		t.Fatalf("canonical probe returned %x, want incoming L1 block and transient counter %x", canonicalCall, wantCall)
	}

	headBefore, err := builder.L2.Client.HeaderByNumber(ctx, nil)
	Require(t, err)
	request := &gethexec.ReplayIncomingMessageRequest{
		ExpectedParentHash: parent.Hash(),
		ExpectedBlockHash:  block.Hash(),
		Message:            msg,
		PostStateCalls: []gethexec.ReplayIncomingMessageStateCall{{
			To: &numberProbe,
		}, {
			To: &numberProbe,
		}},
	}
	var replay gethexec.ReplayIncomingMessageResult
	err = builder.L2.Client.Client().CallContext(ctx, &replay, "arbdebug_replayIncomingMessageV1", request)
	Require(t, err)

	if replay.BlockHash != block.Hash() {
		t.Fatalf("replayed block hash %s, want %s", replay.BlockHash, block.Hash())
	}
	if uint64(replay.BlockNumber) != block.NumberU64() {
		t.Fatalf("replayed block number %d, want %d", replay.BlockNumber, block.NumberU64())
	}
	if replay.StateRoot != block.Root() {
		t.Fatalf("replayed state root %s, want %s", replay.StateRoot, block.Root())
	}
	if len(replay.PostStateCalls) != 2 ||
		uint64(replay.PostStateCalls[0].Status) != types.ReceiptStatusSuccessful ||
		uint64(replay.PostStateCalls[1].Status) != types.ReceiptStatusSuccessful {
		t.Fatalf("unexpected post-state call result: %+v", replay.PostStateCalls)
	}
	// The probe increments storage before returning. Both calls returning one
	// proves each post-state read is fully reverted before the next one.
	for i := range replay.PostStateCalls {
		if !bytes.Equal(replay.PostStateCalls[i].ReturnData, canonicalCall) {
			t.Fatalf("post-state return %d = %x, want canonical %x", i, replay.PostStateCalls[i].ReturnData, canonicalCall)
		}
	}

	var replayedReceipt *types.Receipt
	for _, receipt := range replay.Receipts {
		if receipt.TxHash == tx.Hash() {
			replayedReceipt = receipt
			break
		}
	}
	if replayedReceipt == nil {
		t.Fatalf("replay receipts do not contain transaction %s", tx.Hash())
	}
	if replayedReceipt.Status != canonicalReceipt.Status ||
		replayedReceipt.GasUsed != canonicalReceipt.GasUsed ||
		replayedReceipt.CumulativeGasUsed != canonicalReceipt.CumulativeGasUsed ||
		replayedReceipt.BlockHash != canonicalReceipt.BlockHash {
		t.Fatalf("replayed receipt does not match canonical receipt: replay=%+v canonical=%+v", replayedReceipt, canonicalReceipt)
	}

	headAfter, err := builder.L2.Client.HeaderByNumber(ctx, nil)
	Require(t, err)
	if headAfter.Hash() != headBefore.Hash() {
		t.Fatalf("replay changed canonical head from %s to %s", headBefore.Hash(), headAfter.Hash())
	}

	// Altering any signed incoming-message field must fail the exact block-hash
	// check even though the parent and expected canonical child are unchanged.
	mutatedMessage := *msg
	mutatedMessage.DelayedMessagesRead++
	badRequest := *request
	badRequest.Message = &mutatedMessage
	err = builder.L2.Client.Client().CallContext(ctx, &replay, "arbdebug_replayIncomingMessageV1", &badRequest)
	if err == nil || !strings.Contains(err.Error(), "produced block hash") {
		t.Fatalf("mutated incoming message error = %v, want produced block hash mismatch", err)
	}
}

func deployNumberProbe(t *testing.T, ctx context.Context, client *ethclient.Client, info *BlockchainTestInfo) common.Address {
	t.Helper()
	runtime := []byte{
		0x60, 0x00, 0x54, // SLOAD(0)
		0x60, 0x01, 0x01, // ADD(1)
		0x80, 0x60, 0x00, 0x55, // SSTORE(0, counter), leaving counter on stack
		0x60, 0x20, 0x52, // MSTORE(32, counter)
		0x43, 0x60, 0x00, 0x52, // MSTORE(0, NUMBER)
		0x60, 0x40, 0x60, 0x00, 0xf3, // RETURN(0, 64)
	}
	deployCode := []byte{0x7f} // PUSH32 runtime length
	deployCode = append(deployCode, common.LeftPadBytes(big.NewInt(int64(len(runtime))).Bytes(), 32)...)
	deployCode = append(deployCode,
		0x80,       // DUP1
		0x60, 0x2a, // PUSH1 runtime offset
		0x60, 0x00, 0x39, // CODECOPY(0, offset, length)
		0x60, 0x00, 0xf3, // RETURN(0, length)
	)
	deployCode = append(deployCode, runtime...)

	gas, err := client.EstimateGas(ctx, ethereum.CallMsg{
		From: info.GetAddress("Owner"),
		Data: deployCode,
	})
	Require(t, err)
	gas += gas / 5
	tx := info.PrepareTxTo("Owner", nil, gas, common.Big0, deployCode)
	Require(t, client.SendTransaction(ctx, tx))
	receipt, err := EnsureTxSucceeded(ctx, client, tx)
	Require(t, err)
	return receipt.ContractAddress
}
