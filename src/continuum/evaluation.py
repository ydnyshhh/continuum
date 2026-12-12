from .core.errors import EvaluationError
from .core.models import FrozenTerminalState, Reward
from .core.protocols import Evaluator


def score(evaluator: Evaluator, terminal: FrozenTerminalState) -> Reward:
    try:
        reward = evaluator.evaluate(terminal)
    except Exception as error:
        raise EvaluationError("trusted evaluator failed") from error
    if type(reward) is not int or reward not in (0, 1):
        raise EvaluationError("evaluator returned an out-of-range reward")
    return 0 if reward == 0 else 1
