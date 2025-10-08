
function bench() {
    from=$1
    to=$2
    echo "Benchmarking from block $from to block $to"
    for i in $(seq $from $to); do
        height=$(printf "0x%x" $i)
        getblock='{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["'"$height"'",false],"id":'"$i"'}'
        getreceipts='{"jsonrpc":"2.0","method":"eth_getBlockReceipts","params":["'"$height"'"],"id":'"$i"'}'
        traceblock='{"jsonrpc":"2.0","method":"trace_block","params":["'"$height"'"],"id":'"$i"'}'
        curl -s -X POST http://localhost:8082 \
          -H 'Content-Type: application/json' \
          --data "[$getblock, $getreceipts, $traceblock]"
    done
}

bench 20000000 20000100 & \
bench 20000101 20000200 & \
bench 20000201 20000300 & \
bench 20000301 20000400 & \
bench 20000401 20000500 & \
bench 20000501 20000600 & \
bench 20000601 20000700 & \
bench 20000701 20000800
