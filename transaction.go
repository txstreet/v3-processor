package main

import (
	"encoding/json"
	"math/big"
	"net/http"
	"strings"
)

// Lookups are independent of the finite pool edit log and recent block window.
type receiptLog struct {
	Address string   `json:"address"`
	Topics  []string `json:"topics"`
	Data    string   `json:"data"`
	Index   string   `json:"logIndex"`
}
type authorization struct {
	Address string `json:"address"`
	Nonce   string `json:"nonce"`
	Chain   string `json:"chainId"`
}
type ethDetail struct {
	Envelope       string          `json:"type,omitempty"`
	ChainID        string          `json:"chainId,omitempty"`
	Input          string          `json:"input,omitempty"`
	Logs           *[]receiptLog   `json:"logs,omitempty"`
	Authorizations []authorization `json:"authorizationList,omitempty"`
	Blobs          []string        `json:"blobVersionedHashes,omitempty"`
	BlobGasUsed    string          `json:"blobGasUsed,omitempty"`
	BlobGasPrice   string          `json:"blobGasPrice,omitempty"`
	Base           string          `json:"baseFeePerGas,omitempty"`
	Price          string          `json:"effectiveGasPrice,omitempty"`
	Tx
	Source    string `json:"source"`
	BlockHash string `json:"blockHash,omitempty"`
	Height    uint64 `json:"height,omitempty"`
	Position  uint64 `json:"position,omitempty"`
	Timestamp uint64 `json:"timestamp,omitempty"`
	Contract  string `json:"contract,omitempty"`
}

func lookupEthereum(id, endpoint, name string) (*ethDetail, error) {
	var raw struct {
		transaction
		BlockHash, BlockNumber, TransactionIndex, Type, ChainID string
		AuthorizationList                                       []authorization
		BlobVersionedHashes                                     []string
	}
	if err := rpcAt(endpoint, "eth_getTransactionByHash", []any{id}, &raw); err != nil {
		return nil, err
	}
	row, err := raw.pending()
	if err != nil || row.ID != id {
		return nil, err
	}
	detail := &ethDetail{Tx: row, Source: name, Envelope: raw.Type, ChainID: raw.ChainID, Input: raw.Input, Authorizations: raw.AuthorizationList, Blobs: raw.BlobVersionedHashes}
	if !strings.HasPrefix(raw.BlockHash, "0x") || !validHash(raw.BlockHash[2:]) || num(raw.BlockNumber) == 0 {
		return detail, nil
	}
	detail.BlockHash = raw.BlockHash
	detail.Height = num(raw.BlockNumber)
	if raw.TransactionIndex != "" {
		detail.Position = num(raw.TransactionIndex) + 1
	}
	var receipt struct {
		TransactionHash, BlockHash, GasUsed, EffectiveGasPrice, Status, ContractAddress, BlobGasUsed, BlobGasPrice string
		Logs                                                                                                       *[]receiptLog
	}
	if rpcAt(endpoint, "eth_getTransactionReceipt", []any{id}, &receipt) == nil && receipt.TransactionHash == id && receipt.BlockHash == detail.BlockHash {
		detail.Used = num(receipt.GasUsed)
		price := raw.GasPrice
		if receipt.EffectiveGasPrice != "" {
			price = receipt.EffectiveGasPrice
		}
		detail.Fee = float64(num(price)) / 1e9
		if detail.Used > 0 {
			detail.Paid = new(big.Int).Mul(new(big.Int).SetUint64(num(price)), new(big.Int).SetUint64(detail.Used)).String()
		}
		detail.Contract = receipt.ContractAddress
		detail.Logs = receipt.Logs
		detail.Price = price
		detail.BlobGasUsed, detail.BlobGasPrice = receipt.BlobGasUsed, receipt.BlobGasPrice
		switch receipt.Status {
		case "0x1":
			detail.Execution = "Success"
		case "0x0":
			detail.Execution = "Reverted"
		}
	}
	var header struct{ Hash, Timestamp, BaseFeePerGas string }
	if rpcAt(endpoint, "eth_getBlockByHash", []any{raw.BlockHash, false}, &header) == nil && header.Hash == raw.BlockHash {
		detail.Timestamp = num(header.Timestamp)
		detail.Base = header.BaseFeePerGas
	}
	return detail, nil
}
func ethTransaction(w http.ResponseWriter, r *http.Request) {
	id := strings.ToLower(r.PathValue("id"))
	if !strings.HasPrefix(id, "0x") || !validHash(id[2:]) {
		http.Error(w, "Invalid transaction ID", 400)
		return
	}
	endpoint, name := publicRPC, "PublicNode"
	if r.URL.Query().Get("source") == "tatum" {
		endpoint, name = tatumRPC, "Tatum"
	}
	detail, err := lookupEthereum(id, endpoint, name)
	if detail == nil && r.Context().Err() == nil {
		if endpoint == tatumRPC {
			detail, err = lookupEthereum(id, publicRPC, "PublicNode")
		} else {
			detail, err = lookupEthereum(id, tatumRPC, "Tatum")
		}
	}
	if err != nil || detail == nil {
		http.Error(w, "Transaction unavailable", 502)
		return
	}
	w.Header().Set("Cache-Control", "private, max-age=10")
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(detail)
}
