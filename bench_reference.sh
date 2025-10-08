for i in $(seq 20000000 20001000); do
  hex=$(printf "0x%x" $i)
  curl -s -X POST "https://explorers.api.vault.ledger-test.com/nodes/eth/erigon/" \
    -H 'Authorization: Basic ekxBLWNOTkNQdnhRR3p5eTJEQmo6eDMuQVlzb0pVLk4hd2FMTkpqcmY=' \
    -H 'Content-Type: application/json' \
    --data '{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["'"$hex"'",false],"id":'"$i"'}'
done
