"""异常类型。"""


class RollingSwitchError(Exception):
    """滚动切换相关错误的基类。"""


class ConnectionInitError(RollingSwitchError):
    """底层连接（握手/建连）失败，例如新版本参数不可用。"""


class AdmissionTimeout(RollingSwitchError):
    """在准入/连接队列上等待超过 deadline。"""


class PoolClosedError(RollingSwitchError):
    """连接池已关闭（或正在重建、尚不可用）时仍尝试取用连接。"""


class PoolDrainTimeout(RollingSwitchError):
    """等待旧池在途任务排空超时（长任务不可释放时会触发）。"""

    def __init__(self, message: str, *, held_outstanding: int = 0):
        super().__init__(message)
        self.held_outstanding = held_outstanding


class SwitchUnavailable(RollingSwitchError):
    """切换处于失败/恢复窗口，当前没有可服务的池（优先释放容量策略的代价）。"""
