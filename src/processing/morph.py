"""Silver 형태소 처리: Kiwi 명사 추출과 키워드 정규화 (재설계 S1, 요구 #9 #11 #12).

``extract_nouns`` 는 kiwipiepy 로 일반명사(NNG)와 고유명사(NNP)를 뽑는다. 띄어쓰기 교정
(``Kiwi.space``)과 오타 교정(``tokenize(typos=...)``)은 하지 않는다. 효과가 검증되지 않았고
(요구 #12), 명사가 원문에 없는 모양으로 바뀌면 근거 문장과 맞춰 볼 수 없다.

``normalize_keyword`` 는 추출한 키워드 한 개를 동의어 사전(``config/dictionaries/synonyms.json``,
ReviewCleaner 와 같은 파일)에서 정확히 일치할 때만 대표형으로 바꾼다. 본문 텍스트에는 쓰지
않는다(요구 #9). 사전을 바꾸면 결과가 달라지므로 ``SILVER_VERSION`` 을 올린다.
"""

from __future__ import annotations

from functools import lru_cache
import json
from typing import Dict, List

from src.processing.cleanse import SYNONYMS_PATH

NOUN_TAGS = frozenset({'NNG', 'NNP'})


@lru_cache(maxsize=1)
def _kiwi():
    # 모델 적재에 1~2초가 걸리므로 프로세스마다 한 번만 만든다.
    from kiwipiepy import Kiwi

    return Kiwi()


def extract_nouns(text: str) -> List[str]:
    """``text`` 의 NNG/NNP 형태소를 나온 순서대로 돌려준다. 빈 텍스트는 빈 목록이다."""
    if not text or not text.strip():
        return []
    return [token.form for token in _kiwi().tokenize(text) if token.tag in NOUN_TAGS]


@lru_cache(maxsize=None)
def _synonyms(synonyms_path: str) -> Dict[str, str]:
    with open(synonyms_path, 'r', encoding='utf-8') as f:
        data = json.load(f)
    if not isinstance(data, dict):
        raise ValueError(f'synonym dictionary {synonyms_path} must be a JSON object')
    return data


def normalize_keyword(word: str, synonyms_path: str = SYNONYMS_PATH) -> str:
    """사전에 ``word`` 와 똑같은 항목이 있으면 그 대표형을, 없으면 ``word`` 를 그대로 돌려준다.

    부분 일치나 포함 관계는 보지 않는다('슈퍼쏠' 은 바뀌어도 '슈퍼쏠이' 는 그대로다).
    """
    return _synonyms(synonyms_path).get(word, word)
