"""Active crypto collection and calculation scope."""

RETIRED_CRYPTO_PAIRS = frozenset({'ETH/BTC', 'BTC/BTC', 'BTC/USDT'})


def active_crypto_rows(market='market', symbol='symbol'):
    pairs = ','.join(f"'{pair}'" for pair in sorted(RETIRED_CRYPTO_PAIRS))
    return f"({market}<>'crypto' OR {symbol} NOT IN ({pairs}))"


def validate_crypto_benchmark(benchmark):
    if benchmark in RETIRED_CRYPTO_PAIRS:
        raise ValueError('신규 계산에서 제외된 암호화폐 거래쌍입니다.')
    if not benchmark:
        raise ValueError('같은 통화의 암호화폐 벤치마크를 직접 선택하세요.')
