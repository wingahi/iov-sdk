"""mapping-engine：规则编译、执行与待治理（《05》§1.5）。

``transform`` 仅允许安全的算术/比较/布尔表达式（AST 白名单，不执行任意代码）。
未知枚举不猜测：写 ``pending_governance`` 并返回 ``MAP_ENUM_UNKNOWN``。
"""

from iov_sdk.modules.mapping.compiler import CompiledMapping, CompiledRule, compile_mapping
from iov_sdk.modules.mapping.engine import MappingError, MappingResult, apply_mapping
from iov_sdk.modules.mapping.service import MappingService

__all__ = [
    "CompiledMapping",
    "CompiledRule",
    "MappingError",
    "MappingResult",
    "MappingService",
    "apply_mapping",
    "compile_mapping",
]
