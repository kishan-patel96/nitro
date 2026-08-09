// Copyright 2026, Offchain Labs, Inc.
// For license information, see https://github.com/OffchainLabs/nitro/blob/master/LICENSE.md

package gethexec

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/arbitrum"
	"github.com/ethereum/go-ethereum/arbitrum/retryables"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/state"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/core/vm"

	"github.com/offchainlabs/nitro/arbos/arbostypes"
)

const (
	maxConcurrentIncomingMessageReplays   = 2
	maxIncomingMessageReplayDepth         = 64
	maxIncomingMessagePostStateCalls      = 128
	maxIncomingMessagePostStateData       = 512 * 1024
	maxIncomingMessagePostStateReturnData = 512 * 1024
	maxIncomingMessagePostStateGas        = 5_000_000
	maxIncomingMessagePostStateDuration   = 2 * time.Second
)

// ReplayIncomingMessageRequest is the input to
// arbdebug_replayIncomingMessageV1. expectedBlockHash is the hash signed and
// broadcast by the sequencer; requiring it makes this an exact replay rather
// than a best-effort transaction simulation. The RPC verifies execution, not
// feed authenticity, so callers remain responsible for signature verification.
type ReplayIncomingMessageRequest struct {
	ExpectedParentHash common.Hash                      `json:"expectedParentHash"`
	ExpectedBlockHash  common.Hash                      `json:"expectedBlockHash"`
	Message            *arbostypes.MessageWithMetadata  `json:"message"`
	PostStateCalls     []ReplayIncomingMessageStateCall `json:"postStateCalls,omitempty"`
}

// ReplayIncomingMessageStateCall is a deliberately narrow eth_call-shaped
// read executed against the transient post-message StateDB. Each call is
// reverted before the next call, so one read cannot affect another.
type ReplayIncomingMessageStateCall struct {
	From *common.Address `json:"from,omitempty"`
	To   *common.Address `json:"to"`
	Gas  *hexutil.Uint64 `json:"gas,omitempty"`
	Data hexutil.Bytes   `json:"data,omitempty"`
}

// ReplayIncomingMessageStateCallResult reports one isolated post-state read.
type ReplayIncomingMessageStateCallResult struct {
	Status     hexutil.Uint64 `json:"status"`
	GasUsed    hexutil.Uint64 `json:"gasUsed"`
	ReturnData hexutil.Bytes  `json:"returnData"`
	Error      string         `json:"error,omitempty"`
}

// ReplayIncomingMessageResult reports the exact transient block execution and
// optional reads against its post-state.
type ReplayIncomingMessageResult struct {
	BlockHash      common.Hash                            `json:"blockHash"`
	BlockNumber    hexutil.Uint64                         `json:"blockNumber"`
	StateRoot      common.Hash                            `json:"stateRoot"`
	Receipts       types.Receipts                         `json:"receipts"`
	PostStateCalls []ReplayIncomingMessageStateCallResult `json:"postStateCalls"`
}

// ReplayIncomingMessageV1 executes the same full incoming-message path used by
// canonical block production, including InternalTxStartBlock, but never appends
// the produced block or commits its StateDB. It intentionally accepts every
// incoming-message kind ProduceBlock supports, including delayed-inbox messages.
// This method is registered only in the non-public-by-default arbdebug namespace.
// Namespace visibility is not authentication: operators must bind it to loopback
// or otherwise firewall it.
func (api *ArbDebugAPI) ReplayIncomingMessageV1(ctx context.Context, request *ReplayIncomingMessageRequest) (*ReplayIncomingMessageResult, error) {
	if request == nil {
		return nil, errors.New("missing replay request")
	}
	if api.execEngine == nil || api.backend == nil || api.incomingMessageReplaySlots == nil {
		return nil, errors.New("incoming-message replay is unavailable")
	}
	if request.ExpectedParentHash == (common.Hash{}) {
		return nil, errors.New("expectedParentHash is required")
	}
	if request.ExpectedBlockHash == (common.Hash{}) {
		return nil, errors.New("expectedBlockHash is required")
	}
	if request.Message == nil || request.Message.Message == nil || request.Message.Message.Header == nil {
		return nil, errors.New("message and message.header are required")
	}
	// Live sequencer messages intentionally leave L1BaseFee nil; canonical
	// InternalTxStartBlock interprets nil as zero. Validate only non-nil values.
	if l1BaseFee := request.Message.Message.Header.L1BaseFee; l1BaseFee != nil &&
		(l1BaseFee.Sign() < 0 || l1BaseFee.BitLen() > 256) {
		return nil, errors.New("message.header.baseFeeL1 must be an unsigned 256-bit integer")
	}
	if len(request.Message.Message.L2msg) > arbostypes.MaxL2MessageSize {
		return nil, fmt.Errorf("incoming message payload is too large: %d > %d", len(request.Message.Message.L2msg), arbostypes.MaxL2MessageSize)
	}
	if err := validateReplayPostStateCalls(request.PostStateCalls); err != nil {
		return nil, err
	}

	parent := api.blockchain.GetBlockByHash(request.ExpectedParentHash)
	if parent == nil {
		return nil, fmt.Errorf("expected parent %s not found", request.ExpectedParentHash)
	}
	parentNumber := parent.NumberU64()
	if canonical := api.blockchain.GetCanonicalHash(parentNumber); canonical != request.ExpectedParentHash {
		return nil, fmt.Errorf("expected parent %s is not canonical at block %d", request.ExpectedParentHash, parentNumber)
	}
	head := api.blockchain.CurrentBlock()
	if head == nil || head.Number.Uint64() < parentNumber {
		return nil, errors.New("canonical head is behind expected parent")
	}
	if head.Number.Uint64()-parentNumber > maxIncomingMessageReplayDepth {
		return nil, fmt.Errorf("expected parent is more than %d blocks behind the canonical head", maxIncomingMessageReplayDepth)
	}
	// Speculative replay must never trigger state recovery, which can write to
	// the chain database and turn a read-only RPC into operational work.
	if !api.blockchain.HasState(parent.Root()) {
		return nil, fmt.Errorf("state for expected parent %s is unavailable", request.ExpectedParentHash)
	}
	if parentNumber == math.MaxUint64 {
		return nil, errors.New("expected parent block number overflows")
	}
	childNumber := parentNumber + 1
	if canonicalChild := api.blockchain.GetCanonicalHash(childNumber); canonicalChild != (common.Hash{}) && canonicalChild != request.ExpectedBlockHash {
		return nil, fmt.Errorf("expected block %s was replaced by canonical block %s at height %d", request.ExpectedBlockHash, canonicalChild, childNumber)
	}

	if !api.acquireIncomingMessageReplay() {
		return nil, errors.New("incoming-message replay is busy")
	}
	defer api.releaseIncomingMessageReplay()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Prefetch mode uses MessageReplayContext, whose IsExecutedOnChain is true:
	// ArbOS, gas charging, retryables, and InternalTxStartBlock follow consensus
	// replay semantics. It changes only non-consensus behavior such as commit-mode
	// cache bookkeeping and invalid-transaction logging. Replay may populate
	// Nitro's performance caches, but never appends a block or commits StateDB.
	block, statedb, receipts, err := api.execEngine.createBlockFromMessageAtParent(request.Message, parent, true, false)
	if err != nil {
		return nil, fmt.Errorf("produce incoming-message block: %w", err)
	}
	if block == nil || statedb == nil {
		return nil, errors.New("produce incoming-message block returned an incomplete result")
	}
	// ProduceBlock itself is not context-cancellable. Its work is bounded by
	// Nitro's incoming-message and block-gas limits; honor cancellation before
	// starting the optional post-state reads.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if block.ParentHash() != request.ExpectedParentHash {
		return nil, fmt.Errorf("produced parent hash %s, expected %s", block.ParentHash(), request.ExpectedParentHash)
	}
	if block.NumberU64() != childNumber {
		return nil, fmt.Errorf("produced block number %d, expected %d", block.NumberU64(), childNumber)
	}
	if block.Hash() != request.ExpectedBlockHash {
		return nil, fmt.Errorf("produced block hash %s, expected %s", block.Hash(), request.ExpectedBlockHash)
	}
	// Receipt and Log JSON decoders treat null required slices as missing.
	// ProduceBlock may use nil for empty logs/topics, so normalize only the
	// transient response objects to canonical empty JSON arrays.
	for _, receipt := range receipts {
		if receipt != nil && receipt.Logs == nil {
			receipt.Logs = []*types.Log{}
		}
		if receipt != nil {
			for _, txLog := range receipt.Logs {
				if txLog != nil && txLog.Topics == nil {
					txLog.Topics = []common.Hash{}
				}
			}
		}
	}

	postStateCtx, cancel := context.WithTimeout(ctx, maxIncomingMessagePostStateDuration)
	defer cancel()
	callResults := make([]ReplayIncomingMessageStateCallResult, len(request.PostStateCalls))
	totalReturnData := 0
	for i := range request.PostStateCalls {
		callResults[i], err = api.replayPostStateCall(postStateCtx, statedb, block.Header(), &request.PostStateCalls[i])
		if err != nil {
			return nil, fmt.Errorf("postStateCalls[%d]: %w", i, err)
		}
		if len(callResults[i].ReturnData) > maxIncomingMessagePostStateReturnData-totalReturnData {
			return nil, fmt.Errorf("postStateCalls return data exceeds %d bytes", maxIncomingMessagePostStateReturnData)
		}
		totalReturnData += len(callResults[i].ReturnData)
	}
	// The canonical anchor may have changed while the transient execution was
	// running. Recheck immediately before returning anything actionable.
	if canonical := api.blockchain.GetCanonicalHash(parentNumber); canonical != request.ExpectedParentHash {
		return nil, fmt.Errorf("expected parent %s stopped being canonical during replay", request.ExpectedParentHash)
	}
	if canonicalChild := api.blockchain.GetCanonicalHash(childNumber); canonicalChild != (common.Hash{}) && canonicalChild != request.ExpectedBlockHash {
		return nil, fmt.Errorf("expected block %s was replaced during replay by %s", request.ExpectedBlockHash, canonicalChild)
	}

	return &ReplayIncomingMessageResult{
		BlockHash:      block.Hash(),
		BlockNumber:    hexutil.Uint64(block.NumberU64()),
		StateRoot:      block.Root(),
		Receipts:       receipts,
		PostStateCalls: callResults,
	}, nil
}

func (api *ArbDebugAPI) acquireIncomingMessageReplay() bool {
	select {
	case api.incomingMessageReplaySlots <- struct{}{}:
		return true
	default:
		return false
	}
}

func (api *ArbDebugAPI) releaseIncomingMessageReplay() {
	<-api.incomingMessageReplaySlots
}

func validateReplayPostStateCalls(calls []ReplayIncomingMessageStateCall) error {
	if len(calls) > maxIncomingMessagePostStateCalls {
		return fmt.Errorf("too many postStateCalls: %d > %d", len(calls), maxIncomingMessagePostStateCalls)
	}
	totalData := 0
	for i := range calls {
		if calls[i].To == nil {
			return fmt.Errorf("postStateCalls[%d].to is required", i)
		}
		if calls[i].Gas != nil && uint64(*calls[i].Gas) > maxIncomingMessagePostStateGas {
			return fmt.Errorf("postStateCalls[%d].gas exceeds %d", i, maxIncomingMessagePostStateGas)
		}
		if len(calls[i].Data) > maxIncomingMessagePostStateData-totalData {
			return fmt.Errorf("postStateCalls data exceeds %d bytes", maxIncomingMessagePostStateData)
		}
		totalData += len(calls[i].Data)
	}
	return nil
}

func (api *ArbDebugAPI) replayPostStateCall(ctx context.Context, statedb *state.StateDB, header *types.Header, call *ReplayIncomingMessageStateCall) (ReplayIncomingMessageStateCallResult, error) {
	snapshot := statedb.Snapshot()
	defer statedb.RevertToSnapshot(snapshot)

	data := call.Data
	skipL1Charging := true
	args := arbitrum.TransactionArgs{
		From:           call.From,
		To:             call.To,
		Gas:            call.Gas,
		Data:           &data,
		SkipL1Charging: &skipL1Charging,
	}
	blockContext := core.NewEVMBlockContext(header, api.blockchain, nil)
	if err := args.CallDefaults(maxIncomingMessagePostStateGas, blockContext.BaseFee, api.backend.ChainConfig().ChainID); err != nil {
		return ReplayIncomingMessageStateCallResult{}, err
	}
	runCtx := core.NewMessageEthcallContext()
	msg := args.ToMessage(blockContext.BaseFee, maxIncomingMessagePostStateGas, header, statedb, runCtx, true)
	gasPool := new(core.GasPool).AddGas(maxIncomingMessagePostStateGas)

	msg, result, err := core.InterceptRPCMessage(msg, ctx, statedb, header, api.backend, &blockContext)
	if err != nil {
		return ReplayIncomingMessageStateCallResult{}, err
	}
	if result == nil {
		if msg.GasPrice.Sign() == 0 {
			blockContext.BaseFeeInBlock = new(big.Int).Set(blockContext.BaseFee)
			blockContext.BaseFee = new(big.Int)
		}
		arbOSVersion := types.DeserializeHeaderExtraInformation(header).ArbOSFormatVersion
		rules := api.backend.ChainConfig().Rules(blockContext.BlockNumber, blockContext.Random != nil, blockContext.Time, arbOSVersion)
		precompiles := vm.ActivePrecompiledContracts(rules)
		evm := api.backend.GetEVM(ctx, statedb, header, &vm.Config{NoBaseFee: true}, &blockContext)
		evm.SetPrecompiles(precompiles)

		done := make(chan struct{})
		go func() {
			select {
			case <-ctx.Done():
				evm.Cancel()
			case <-done:
			}
		}()
		result, err = core.ApplyMessage(evm, msg, gasPool)
		close(done)
		if evm.Cancelled() {
			if err := ctx.Err(); err != nil {
				return ReplayIncomingMessageStateCallResult{}, err
			}
			return ReplayIncomingMessageStateCallResult{}, errors.New("post-state execution cancelled")
		}
		if err != nil {
			return ReplayIncomingMessageStateCallResult{}, err
		}
		// Keep the post-state read on the shared eth_call application path. The
		// enclosing StateDB snapshot covers any scheduled retryable work as well,
		// and the deferred revert prevents call side effects from leaking into the
		// next read or the replay result.
		result, err = retryables.RunScheduledTxes(ctx, api.backend, statedb, header, blockContext, runCtx, result, nil)
		if err != nil {
			return ReplayIncomingMessageStateCallResult{}, err
		}
	}
	if err := statedb.Error(); err != nil {
		return ReplayIncomingMessageStateCallResult{}, err
	}

	response := ReplayIncomingMessageStateCallResult{
		Status:     hexutil.Uint64(types.ReceiptStatusSuccessful),
		GasUsed:    hexutil.Uint64(result.UsedGas),
		ReturnData: result.ReturnData,
	}
	if result.Failed() {
		response.Status = hexutil.Uint64(types.ReceiptStatusFailed)
		response.Error = result.Err.Error()
	}
	return response, nil
}
