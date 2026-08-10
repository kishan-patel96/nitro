// Copyright 2021-2026, Offchain Labs, Inc.
// For license information, see https://github.com/OffchainLabs/nitro/blob/master/LICENSE.md

package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/arbitrum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/log"
	"github.com/gorilla/websocket"
)

const (
	// Uniswap V2 Sync(uint112, uint112) — used by all UniswapV2-compatible
	// forks (SushiSwap, PancakeSwap V2, Camelot V2, Solidly V2, etc.). The
	// arbTrader applies the updated reserves directly from event data.
	uniswapV2SyncTopic = "0x1c411e9a96e071241c2f21f7726b17ae89e3cab4c78be50e062b03a9fffbbad1"
	// Solidly Sync(uint256,uint256) — used by Ramses V1 and Chronos on Arbitrum.
	solidlyV2SyncTopic = "0xcf2aa50876cdfbb541206f89af0ee78d44a2abf8d328e37fa4917f982149848a"
	// Uniswap V3 Swap(address,address,int256,int256,uint160,uint128,int24) —
	// same topic as Algebra V1 / Camelot V3 (the event types are identical,
	// Camelot's directional-fee info is emitted separately via Fee() which we
	// don't need because globalState() already exposes both fees).
	uniswapV3SwapTopic = "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"
	// PancakeSwap V3 extended Swap with two extra uint128 protocol-fee fields
	// makes the topic different:
	//   Swap(address,address,int256,int256,uint160,uint128,int24,uint128,uint128)
	// The first five non-indexed fields (amount0, amount1, sqrtPriceX96,
	// liquidity, tick) are binary-identical to stock V3, so the existing
	// trader V3 partial-update decoder handles the payload unchanged and we
	// only need to surface the topic here so it reaches the trader at all.
	pancakeV3SwapTopic  = "0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83"
	uniswapV4SwapTopic  = "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f"
	balancerV2SwapTopic = "0x2170c741c41531aec20e7c107c24eecfdd15e69c9bb0a8dd37b1840b9e0b207b"
	balancerV3SwapTopic = "0x0874b2d545cb271cdbda4e093020c452328b24af12382ed62c4d00f5c26709db"

	// Curve StableSwap-NG mutations cannot be represented by the trader's
	// pending overlay. Surface their physical pool addresses as route guards
	// instead of modeled rows so the trader never quotes stale Curve state.
	curveStableNGTokenExchangeTopic            = "0x8b3e96f2b889fa771c53c981b40daf005f63f637f1869f707052d15a3dd97140"
	curveStableNGAddLiquidityTopic             = "0x189c623b666b1b45b83d7178f39b8c087cb09774317ca2f53c2d3c3726f222a2"
	curveStableNGRemoveLiquidityTopic          = "0x347ad828e58cbe534d8f6b67985d791360756b18f0d95fd9f197a66cc46480ea"
	curveStableNGRemoveLiquidityOneTopic       = "0x6f48129db1f37ccb9cc5dd7e119cb32750cabdf75b48375d730d26ce3659bbe1"
	curveStableNGRemoveLiquidityImbalanceTopic = "0x3631c28b1f9dd213e0319fb167b554d76b6c283a41143eb400a0d1adb1af1755"
	curveStableNGRampATopic                    = "0xa2b71ec6df949300b59aab36b55e189697b750119dd349fcfa8c0f779e83c254"
	curveStableNGStopRampATopic                = "0x46e22fb3709ad289f62ce63d469248536dbc78d82b84a3d7e74ad606dc201938"
	curveStableNGApplyNewFeeTopic              = "0x750d10a7f37466ce785ee6bcb604aac543358db42afbcc332a3c12a49c80bf6d"

	arbitrumUniswapV4PoolManager = "0x360e68faccca8ca495c1b759fd9eee466db9fb32"
	balancerV2Vault              = "0xba12222222228d8ba445958a75a0704d566bf2c8"
	arbitrumBalancerV3Vault      = "0xba1333333333a1ba1108e8412f11850a5c319ba9"
)

type swapStreamMessage struct {
	BlockNumber    uint64     `json:"blockNumber,omitempty"`
	Topics         []string   `json:"topics,omitempty"`
	AllTopics      [][]string `json:"allTopics,omitempty"`
	TxHashes       []string   `json:"txHashes,omitempty"`
	Addresses      []string   `json:"addresses,omitempty"`
	Datas          []string   `json:"datas,omitempty"`
	Removed        []bool     `json:"removed,omitempty"`
	BlockedPoolIDs []string   `json:"blockedPoolIds,omitempty"`
}

var swapStreamUpgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(_ *http.Request) bool {
		return true
	},
}

func startSwapStreamServer(ctx context.Context, apiBackend *arbitrum.APIBackend, listenAddr string) error {
	if apiBackend == nil {
		return fmt.Errorf("swap stream api backend is nil")
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/newblocks", func(w http.ResponseWriter, r *http.Request) {
		handleSwapStreamNewBlocks(apiBackend, w, r)
	})

	server := &http.Server{
		Addr:    listenAddr,
		Handler: mux,
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil && err != http.ErrServerClosed {
			log.Warn("swap stream websocket server shutdown failed", "err", err)
		}
	}()

	go func() {
		log.Info("swap stream websocket server started", "addr", listenAddr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("swap stream websocket server failed", "err", err)
		}
	}()

	return nil
}

func handleSwapStreamNewBlocks(apiBackend *arbitrum.APIBackend, w http.ResponseWriter, r *http.Request) {
	ws, err := swapStreamUpgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Warn("swap stream websocket upgrade failed", "err", err)
		http.Error(w, "failed to upgrade websocket", http.StatusBadRequest)
		return
	}
	defer ws.Close()

	// Subscribe to ChainEvent so we get notified for EVERY newly-committed
	// block, including blocks that contain zero logs. The logs-only feed
	// (SubscribeLogsEvent) was previously used here, but go-ethereum
	// suppresses it on empty-log blocks (core/blockchain.go:1866 — "if
	// len(logs) > 0 { bc.logsFeed.Send(logs) }"), so the trader would
	// silently skip any block with no AMM activity. Skipping blocks
	// breaks the invariant that the trader's flush (flushInterval=1)
	// fires once per block; with gaps it can go arbitrarily many blocks
	// without picking up any state drift. v3.9.8's ChainEvent only
	// carries the header, so we look receipts up by hash.
	eventCh := make(chan core.ChainEvent, 256)
	sub := apiBackend.SubscribeChainEvent(eventCh)
	defer sub.Unsubscribe()

	for {
		select {
		case err := <-sub.Err():
			if err != nil {
				log.Warn("swap stream chain subscription failed", "err", err)
			}
			return
		case evt, open := <-eventCh:
			if !open {
				return
			}

			var allLogs []*types.Log
			if evt.Header != nil {
				receipts, err := apiBackend.GetReceipts(r.Context(), evt.Header.Hash())
				if err != nil {
					log.Warn("swap stream receipt lookup failed", "block", evt.Header.Number, "err", err)
				}
				for _, rc := range receipts {
					allLogs = append(allLogs, rc.Logs...)
				}
			}
			message := extractSwapLogData(allLogs)
			if evt.Header != nil && evt.Header.Number != nil {
				message.BlockNumber = evt.Header.Number.Uint64()
			}

			// Always send — empty `Addresses` is a heartbeat letting the
			// trader know this block was processed and no relevant swap
			// events fired. This keeps flushInterval=1 cadence honest.
			if err := ws.WriteJSON(message); err != nil {
				log.Debug("swap stream websocket client disconnected", "err", err)
				return
			}
		}
	}
}

func extractSwapLogData(logs []*types.Log) swapStreamMessage {
	var topics, addresses, datas, txHashes []string
	var allTopics [][]string
	var removed []bool
	var blockedPoolIDs []string
	var blockedPoolIDSet map[string]struct{}

	for _, eventLog := range logs {
		if len(eventLog.Topics) == 0 {
			continue
		}

		topic := strings.ToLower(eventLog.Topics[0].String())
		logAddress := strings.ToLower(eventLog.Address.String())
		if isCurveStableNGMutationTopic(topic) {
			if blockedPoolIDSet == nil {
				blockedPoolIDSet = make(map[string]struct{})
			}
			if _, seen := blockedPoolIDSet[logAddress]; !seen {
				blockedPoolIDSet[logAddress] = struct{}{}
				blockedPoolIDs = append(blockedPoolIDs, logAddress)
			}
			continue
		}

		switch {
		case topic == uniswapV2SyncTopic || topic == solidlyV2SyncTopic || topic == uniswapV3SwapTopic || topic == pancakeV3SwapTopic:
			topics = append(topics, topic)
			allTopics = append(allTopics, nil)
			addresses = append(addresses, logAddress)
		case topic == uniswapV4SwapTopic && logAddress == arbitrumUniswapV4PoolManager && len(eventLog.Topics) > 1:
			topics = append(topics, topic)
			allTopics = append(allTopics, nil)
			addresses = append(addresses, strings.ToLower(eventLog.Topics[1].String()))
		case topic == balancerV2SwapTopic && logAddress == balancerV2Vault && len(eventLog.Topics) > 1:
			poolID := strings.ToLower(eventLog.Topics[1].String())
			if len(poolID) < 42 {
				continue
			}

			topics = append(topics, topic)
			addresses = append(addresses, poolID[:42])
			allTopics = append(allTopics, collectAllTopics(eventLog.Topics))
		case topic == balancerV3SwapTopic && logAddress == arbitrumBalancerV3Vault && len(eventLog.Topics) > 1:
			poolTopic := strings.ToLower(eventLog.Topics[1].String())
			if len(poolTopic) < 66 {
				continue
			}

			topics = append(topics, topic)
			addresses = append(addresses, "0x"+poolTopic[26:])
			allTopics = append(allTopics, collectAllTopics(eventLog.Topics))
		default:
			continue
		}

		datas = append(datas, "0x"+hex.EncodeToString(eventLog.Data))
		removed = append(removed, eventLog.Removed)
		txHashes = append(txHashes, eventLog.TxHash.String())
	}

	return swapStreamMessage{
		Topics:         topics,
		AllTopics:      allTopics,
		TxHashes:       txHashes,
		Addresses:      addresses,
		Datas:          datas,
		Removed:        removed,
		BlockedPoolIDs: blockedPoolIDs,
	}
}

func isCurveStableNGMutationTopic(topic string) bool {
	switch topic {
	case curveStableNGTokenExchangeTopic,
		curveStableNGAddLiquidityTopic,
		curveStableNGRemoveLiquidityTopic,
		curveStableNGRemoveLiquidityOneTopic,
		curveStableNGRemoveLiquidityImbalanceTopic,
		curveStableNGRampATopic,
		curveStableNGStopRampATopic,
		curveStableNGApplyNewFeeTopic:
		return true
	default:
		return false
	}
}

func collectAllTopics(logTopics []common.Hash) []string {
	allTopics := make([]string, 0, len(logTopics))
	for _, topic := range logTopics {
		allTopics = append(allTopics, strings.ToLower(topic.String()))
	}
	return allTopics
}
