from dataclasses import dataclass
from typing import Optional

@dataclass
class LiquidityPair:
    address: str
    token0_symbol: str
    token0_address: str  
    token1_symbol: str
    token1_address: str  
    tvl: float
    volume: float
    fee_tier: Optional[float] = None