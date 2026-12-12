"""Tests for src/processing/morph.py (Silver redesign S1).

kiwipiepy runs here for real, on this host's architecture, with its packaged model
(kiwipiepy-model); the sentences are synthetic, not review text.
"""

import json

import pytest

from src.processing.cleanse import SYNONYMS_PATH
from src.processing.morph import extract_nouns, normalize_keyword


@pytest.mark.parametrize(
    ('text', 'expected'),
    [
        ('신한은행 앱에서 공인인증서 갱신이 안 돼요', ['신한은행', '앱', '공인', '인증서', '갱신']),
        ('토스 송금 수수료가 비싸요', ['토스', '송금', '수수료']),
        ('카카오뱅크 대출 한도 조회가 안 됨', ['카카오', '뱅크', '대출', '한도', '조회']),
        ('업데이트 후 앱이 꺼져요', ['업데이트', '후', '앱']),
        # 의존명사(NNB '번'), 영문 자리표시(SL 'TEL'), 기호, 반복 자모는 명사가 아니다.
        ('1~2번 기다렸는데 [TEL] 로 연락 주세요 ㅋㅋㅋㅋ', ['연락']),
        ('', []),
        (' \n\t', []),
    ],
)
def test_extract_nouns_returns_nng_and_nnp_in_order(text, expected):
    assert extract_nouns(text) == expected


def test_extract_nouns_keeps_the_text_as_written():
    # 띄어쓰기를 고치면 '대학생 선교회' 처럼 붙을 수 있는 자리도 원문의 공백대로 나눈다.
    assert extract_nouns('대학 생선 교회에서') == ['대학', '생선', '교회']
    # 오타 교정을 하지 않는다: '이채' 를 '이체' 로 고치지 않는다.
    # kiwipiepy 0.25.1 의 tokenize(typos='basic') 는 여기서 ['계좌', '이체'] 를 낸다.
    assert extract_nouns('계좌이채 해야하는데') == ['계좌', '이채']
    # 돌려준 명사는 모두 원문에 그 모양 그대로 있다.
    text = '앱이꺼져요업데이트좀해주세요 로그인이 자꾸 풀려서 계좌이체를 못 하겠어요'
    nouns = extract_nouns(text)
    assert nouns and all(noun in text for noun in nouns)


@pytest.fixture
def tmp_synonyms(tmp_path):
    path = tmp_path / 'synonyms.json'
    path.write_text(json.dumps({'게좌이체': '계좌이체', '슈퍼쏠': '신한슈퍼솔'}, ensure_ascii=False))
    return str(path)


def test_normalize_keyword_maps_only_an_exact_entry(tmp_synonyms):
    assert normalize_keyword('게좌이체', tmp_synonyms) == '계좌이체'
    assert normalize_keyword('슈퍼쏠', tmp_synonyms) == '신한슈퍼솔'
    # 항목을 품고 있거나 항목의 일부인 단어는 그대로 둔다.
    assert normalize_keyword('게좌이체가', tmp_synonyms) == '게좌이체가'
    assert normalize_keyword('앱슈퍼쏠', tmp_synonyms) == '앱슈퍼쏠'
    assert normalize_keyword('슈퍼', tmp_synonyms) == '슈퍼'
    assert normalize_keyword('계좌이체', tmp_synonyms) == '계좌이체'


def test_normalize_keyword_reads_the_shipped_dictionary_by_default():
    with open(SYNONYMS_PATH, encoding='utf-8') as f:
        shipped = json.load(f)
    assert normalize_keyword('슈퍼쏠') == shipped['슈퍼쏠']
    assert normalize_keyword('슈퍼쏠이') == '슈퍼쏠이'
