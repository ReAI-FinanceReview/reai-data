from datetime import date
import json
from types import SimpleNamespace
import unicodedata
from unittest.mock import MagicMock

import pyarrow as pa
import pytest
from uuid6 import uuid7

from src.models.enums import ProcessingStatusType
from src.processing.cleanse import (
    PROFANITY_PATH,
    SYNONYMS_PATH,
    ReviewCleaner,
    ReviewCleaningPipeline,
    load_bronze_parquet,
    normalize_unicode,
    normalize_whitespace,
    remove_emojis,
    reduce_repeated_chars,
    remove_special_chars,
    mask_pii,
    write_silver_parquet,
)


# ========================================
# normalize_unicode
# ========================================

def test_normalize_unicode_fullwidth_to_ascii():
    assert normalize_unicode('１２３') == '123'

def test_normalize_unicode_preserves_compatibility_jamo():
    # 호환 자모는 원형으로 남아야 한다. NFKC 는 ㅅ(U+3145)을 초성 ᄉ(U+1109)으로
    # 바꿔 버려 profanity 사전의 초성 표기가 구조적으로 매칭 불가가 된다 (#91).
    assert normalize_unicode('\u3145\u3142') == '\u3145\u3142'
    assert normalize_unicode('\u3145발') == '\u3145발'

def test_normalize_unicode_hangul_composed():
    # NFC 는 분해된 한글 자모를 음절로 결합해야 한다
    # 'ㄱ' + 'ㅏ' + 'ㄱ' decomposed form
    decomposed = '\u1100\u1161\u11A8'
    result = normalize_unicode(decomposed)
    assert result == '각'

def test_normalize_unicode_empty():
    assert normalize_unicode('') == ''

def test_normalize_unicode_spreads_unit_symbols():
    # NFC 는 단위기호를 펴지 않고 remove_special_chars 가 통째로 지운다 (#110).
    assert normalize_unicode('500\u338f') == '500kg'  # ㎏
    assert normalize_unicode('10\u33a1') == '10m2'  # ㎡
    assert normalize_unicode('35\u2103') == '35\u00b0C'  # ℃

def test_normalize_unicode_ports_listed_symbols_as_nfkc():
    # 옮기는 범위를 표와 따로 적어 둔다 (#110). 표에서 문자가 빠지거나 범위가 줄면 실패한다.
    # 나눗셈 빗금(U+2215)으로 펴지는 분수 단위는 빗금이 지워져 다른 단위가 되므로 옮기지 않는다.
    ported = [*range(0x2024, 0x2027), 0x2103, 0x2109, *range(0x3380, 0x33E0)]
    fraction_units = {0x33A7, 0x33A8, 0x33AE, 0x33AF, 0x33C6, 0x33DE, 0x33DF}  # ㎧ ㎨ ㎮ ㎯ ㏆ ㏞ ㏟
    for code in ported:
        char = chr(code)
        expected = char if code in fraction_units else unicodedata.normalize('NFKC', char)
        assert normalize_unicode(char) == expected, f'U+{code:04X}'

def test_normalize_unicode_symbol_table_edges():
    assert normalize_unicode('\u2024') == '.'  # 한 점 리더
    assert normalize_unicode('\u2109') == '\u00b0F'  # ℉
    assert normalize_unicode('\u3380') == 'pA'  # ㎀
    assert normalize_unicode('\u33dd') == 'Wb'  # ㏝, 옮기는 마지막 단위
    # 범위 바로 바깥의 호환 문자는 건드리지 않는다.
    for code in (0x2023, 0x2027, 0x2102, 0x2108, 0x210A, 0x337F, 0x33E0):
        assert normalize_unicode(chr(code)) == chr(code), f'U+{code:04X}'

def test_normalize_unicode_spreads_ellipsis():
    # 말줄임표가 지워지면 앞뒤 어절이 붙는다 (#110).
    assert normalize_unicode('뜨고\u2026여러모로') == '뜨고...여러모로'
    assert normalize_unicode('\u2025') == '..'

def test_normalize_unicode_keeps_circled_and_parenthesized():
    # ①은 \w 라 그대로 남고, ㈜를 '(주)'로 펴면 뒤 이름에 '주'가 붙으므로 옮기지 않는다.
    assert normalize_unicode('\u2460') == '\u2460'  # ①
    assert normalize_unicode('\u321c카카오뱅크') == '\u321c카카오뱅크'  # ㈜


# ========================================
# remove_emojis
# ========================================

def test_remove_emojis_removes_emoji():
    result = remove_emojis('앱이 너무 좋아요 😊👍')
    assert '😊' not in result
    assert '👍' not in result

def test_remove_emojis_keeps_text():
    result = remove_emojis('앱이 너무 좋아요 😊')
    assert '앱이' in result

def test_remove_emojis_no_emoji():
    text = '그냥 텍스트입니다'
    assert remove_emojis(text) == text

def test_remove_emojis_only_emojis():
    result = remove_emojis('😀😃😄')
    assert result.strip() == ''


# ========================================
# reduce_repeated_chars
# ========================================

def test_reduce_repeated_hangul_jamo():
    assert reduce_repeated_chars('ㅋㅋㅋㅋ') == 'ㅋㅋ'

def test_reduce_repeated_ascii():
    assert reduce_repeated_chars('hhhh') == 'hh'

def test_reduce_repeated_exactly_two_unchanged():
    assert reduce_repeated_chars('ㅋㅋ') == 'ㅋㅋ'

def test_reduce_repeated_mixed():
    result = reduce_repeated_chars('좋아요ㅎㅎㅎㅎ')
    assert 'ㅎㅎㅎㅎ' not in result
    assert '좋아요' in result


# ========================================
# remove_special_chars
# ========================================

def test_remove_special_chars_keeps_punctuation():
    result = remove_special_chars('좋아요! 정말? 최고.')
    assert '!' in result
    assert '?' in result
    assert '.' in result

def test_remove_special_chars_removes_colon_parenthesis():
    result = remove_special_chars('계좌: (비밀)')
    assert ':' not in result
    assert '(' not in result
    assert ')' not in result

def test_remove_special_chars_keeps_korean_numbers():
    result = remove_special_chars('앱 평점 5점!')
    assert '앱' in result
    assert '5' in result
    assert '!' in result


# ========================================
# mask_pii
# ========================================

def test_mask_pii_account_10digit():
    result = mask_pii('계좌번호는 1234567890 입니다')
    assert '[ACC]' in result
    assert '1234567890' not in result

def test_mask_pii_account_dash():
    result = mask_pii('계좌: 123-456-789012')
    assert '[ACC]' in result

def test_mask_pii_phone():
    result = mask_pii('전화번호 010-1234-5678로 연락')
    assert '[TEL]' in result
    assert '010-1234-5678' not in result

def test_mask_pii_email():
    result = mask_pii('이메일: user@example.com 보내주세요')
    assert '[EMAIL]' in result
    assert 'user@example.com' not in result

def test_mask_pii_no_pii():
    text = '그냥 좋은 앱입니다'
    assert mask_pii(text) == text

def test_mask_pii_preserves_name():
    result = mask_pii('홍길동씨가 계좌 1234567890으로 이체')
    assert '홍길동' in result
    assert '[ACC]' in result


# ========================================
# normalize_whitespace
# ========================================

def test_normalize_whitespace_multiple_spaces():
    assert normalize_whitespace('편리  하고  좋아요') == '편리 하고 좋아요'

def test_normalize_whitespace_tabs_and_newlines():
    assert normalize_whitespace('편리\t빠르고\n좋아요') == '편리 빠르고 좋아요'

def test_normalize_whitespace_mixed():
    assert normalize_whitespace('좋은  \t앱\n\n입니다') == '좋은 앱 입니다'

def test_normalize_whitespace_single_space_unchanged():
    text = '편리하고 빠른 앱'
    assert normalize_whitespace(text) == text

def test_normalize_whitespace_empty():
    assert normalize_whitespace('') == ''


# ========================================
# ReviewCleaner
# ========================================


@pytest.fixture
def tmp_synonyms(tmp_path):
    data = {"게좌이체": "계좌이체", "이채": "이체"}
    (tmp_path / "synonyms.json").write_text(json.dumps(data, ensure_ascii=False))
    return str(tmp_path / "synonyms.json")


@pytest.fixture
def tmp_profanity(tmp_path):
    # list 형식으로 테스트 (dict 형식도 지원해야 함)
    data = ["욕설1", "욕설2"]
    (tmp_path / "profanity.json").write_text(json.dumps(data, ensure_ascii=False))
    return str(tmp_path / "profanity.json")


def test_cleaner_synonym_correction(tmp_synonyms, tmp_profanity):
    cleaner = ReviewCleaner(synonyms_path=tmp_synonyms, profanity_path=tmp_profanity)
    result = cleaner.clean('게좌이체가 안 돼요')
    assert '계좌이체' in result
    assert '게좌이체' not in result


def test_cleaner_profanity_masking(tmp_synonyms, tmp_profanity):
    cleaner = ReviewCleaner(synonyms_path=tmp_synonyms, profanity_path=tmp_profanity)
    result = cleaner.clean('욕설1 진짜 별로야')
    assert '[SLANG]' in result
    assert '욕설1' not in result


@pytest.fixture
def tmp_profanity_chosung(tmp_path):
    # 초성 표기 비속어. 정규화가 호환 자모를 초성으로 바꾸면 매칭되지 않는다.
    data = {"\u3145\u3142": "[PROFANITY]"}
    (tmp_path / "profanity_chosung.json").write_text(json.dumps(data, ensure_ascii=False))
    return str(tmp_path / "profanity_chosung.json")


def test_cleaner_masks_chosung_profanity(tmp_synonyms, tmp_profanity_chosung):
    # #91 회귀 가드: 정규화가 호환 자모를 보존해야 초성 비속어가 탐지된다.
    cleaner = ReviewCleaner(
        synonyms_path=tmp_synonyms, profanity_path=tmp_profanity_chosung
    )
    result = cleaner.clean('\u3145\u3142 진짜 안됨')
    assert '[PROFANITY]' in result
    assert '\u3145\u3142' not in result


def test_cleaner_full_pipeline(tmp_synonyms, tmp_profanity):
    cleaner = ReviewCleaner(synonyms_path=tmp_synonyms, profanity_path=tmp_profanity)
    text = '게좌이체😊ㅋㅋㅋㅋ 욕설1 010-1234-5678'
    result = cleaner.clean(text)
    assert '계좌이체' in result
    assert '😊' not in result
    assert 'ㅋㅋㅋㅋ' not in result
    assert '[SLANG]' in result
    assert '[TEL]' in result


@pytest.mark.parametrize(
    ('text', 'expected'),
    [
        ('용량이 500\u338f 이라고 표시됨', '용량이 500kg 이라고 표시됨'),
        ('온도가 35\u2103 로 나옴', '온도가 35C 로 나옴'),
        ('매번 오류나뜨고\u2026여러모로 불편', '매번 오류나뜨고..여러모로 불편'),
        # 분수 단위는 펴지 않고 지운다. 펴면 빗금이 지워져 '10ms'(밀리초)가 된다.
        ('속도 10\u33a7 넘음', '속도 10 넘음'),
    ],
)
def test_cleaner_keeps_units_and_ellipsis_boundaries(tmp_synonyms, tmp_profanity, text, expected):
    # #110 회귀 가드: 정제 전 과정을 거쳐도 단위가 남고, 말줄임표 자리에서 어절이 붙지 않는다.
    cleaner = ReviewCleaner(synonyms_path=tmp_synonyms, profanity_path=tmp_profanity)
    assert cleaner.clean(text) == expected


@pytest.mark.parametrize(
    ('text', 'expected'),
    [
        # 펼친 단위(㎏ -> kg)가 앞뒤에 붙어도 계좌번호를 가린다 (#110 리뷰).
        ('계좌 123-456-789012\u338f', '계좌 [ACC]kg'),
        ('\u338f123-456-789012', 'kg[ACC]'),
        # 같은 경계 문제로 #110 전에도 새던 형태다.
        ('계좌 123-456-789012kg', '계좌 [ACC]kg'),
        ('계좌 123-456-789012원', '계좌 [ACC]원'),
        ('계좌123-456-789012로 보냄', '계좌[ACC]로 보냄'),
        # 마지막 묶음이 3자리 미만인 날짜는 계좌가 아니다.
        ('2026-12-05 업데이트', '20261205 업데이트'),
    ],
)
def test_cleaner_masks_dashed_account_next_to_letters(tmp_synonyms, tmp_profanity, text, expected):
    cleaner = ReviewCleaner(synonyms_path=tmp_synonyms, profanity_path=tmp_profanity)
    assert cleaner.clean(text) == expected


def test_cleaner_empty_text(tmp_synonyms, tmp_profanity):
    cleaner = ReviewCleaner(synonyms_path=tmp_synonyms, profanity_path=tmp_profanity)
    assert cleaner.clean('') == ''
    assert cleaner.clean(None) is None


@pytest.fixture
def tmp_profanity_dict(tmp_path):
    # dict 형식 profanity도 지원 확인
    data = {"욕설A": "[MASK]", "욕설B": "[MASK]"}
    (tmp_path / "profanity_dict.json").write_text(json.dumps(data, ensure_ascii=False))
    return str(tmp_path / "profanity_dict.json")


def test_cleaner_profanity_dict_format(tmp_synonyms, tmp_profanity_dict):
    cleaner = ReviewCleaner(synonyms_path=tmp_synonyms, profanity_path=tmp_profanity_dict)
    result = cleaner.clean('욕설A 이 앱은 별로')
    assert '[MASK]' in result
    assert '욕설A' not in result


@pytest.fixture
def tmp_profanity_modes(tmp_path):
    # 매칭 모드별 항목 (#92). 문자열 값은 substring, 객체 값은 match 로 경계를 정한다.
    data = {
        "병신": "[PROFANITY]",
        "ㅅㅂ": "[PROFANITY]",
        "ㅉ": "[CONTEMPT]",
        "ㅉㅉ": "[CONTEMPT]",
        "꺼져": {"category": "[THREAT]", "match": "word_end"},
        "쳐": {"category": "[PROFANITY]", "match": "word"},
        "tlqkf": "[PROFANITY]",
        "sibal": "[PROFANITY]",
    }
    (tmp_path / "profanity_modes.json").write_text(json.dumps(data, ensure_ascii=False))
    return str(tmp_path / "profanity_modes.json")


@pytest.mark.parametrize(
    ('text', 'expected'),
    [
        # word_end: 어절 끝에서만 치환하고 앞은 붙어도 된다.
        ('앱이 꺼져요', '앱이 꺼져요'),
        ('걍꺼져 ㅗ', '걍[THREAT] ㅗ'),
        ('계속 꺼져서 불편', '계속 꺼져서 불편'),
        # word: 독립 어절일 때만 치환한다.
        ('고쳐주세요', '고쳐주세요'),
        ('고쳐 주세요', '고쳐 주세요'),
        ('4시간이나 쳐 해', '4시간이나 [PROFANITY] 해'),
        # word 의 뒤 경계: 어절 맨 앞의 쳐 뒤에 글자가 붙으면 그대로 둔다.
        ('쳐다보지도 않음', '쳐다보지도 않음'),
        ('비번을 쳐서 넣음', '비번을 쳐서 넣음'),
        # 알려진 한계: 입력한다는 뜻의 쳐도 띄어 쓰면 독립 어절이라 치환된다.
        ('비번 다시 쳐 봐도 안돼요', '비번 다시 [PROFANITY] 봐도 안돼요'),
        # substring(문자열 값): 어절 안에서도 치환한다.
        ('이런병신같은앱', '이런[PROFANITY]같은앱'),
        ('ㅅㅂㅅㅂ', '[PROFANITY][PROFANITY]'),
        # 한 위치에서는 긴 항목이 먼저 맞는다.
        ('ㅉㅉ 진짜', '[CONTEMPT] 진짜'),
        # substring 도 ASCII 영숫자에 붙은 항목은 그대로 둔다(이전 flashtext 경계와 같음).
        ('ㅅㅂa 3G병신', 'ㅅㅂa 3G병신'),
        # 대소문자는 flashtext 처럼 무시한다.
        ('TLQKF 앱', '[PROFANITY] 앱'),
        ('Tlqkf앱', '[PROFANITY]앱'),
        # 대소문자를 무시하면 맞은 원문이 항목과 다를 수 있다(긴 s, 점 없는 i).
        ('\u017fibal 앱', '[PROFANITY] 앱'),
        ('s\u0131bal 앱', '[PROFANITY] 앱'),
    ],
)
def test_cleaner_profanity_match_modes(tmp_synonyms, tmp_profanity_modes, text, expected):
    cleaner = ReviewCleaner(synonyms_path=tmp_synonyms, profanity_path=tmp_profanity_modes)
    assert cleaner.clean(text) == expected


@pytest.mark.parametrize(
    ('data', 'message'),
    [
        ({"꺼져": {"category": "[THREAT]", "match": "exact"}}, "unknown match mode"),
        # match 가 빠지거나 키 이름이 틀리면 substring 으로 떨어지지 않고 실패한다.
        ({"꺼져": {"category": "[THREAT]"}}, "exactly"),
        ({"꺼져": {"category": "[THREAT]", "mode": "word_end"}}, "exactly"),
        ({"꺼져": {"category": "[THREAT]", "match": "word_end", "note": "x"}}, "exactly"),
        ({"꺼져": None}, "exactly"),
        # 태그는 Gold 스킵 검사가 지우는 [UPPER_CASE] 모양이어야 한다.
        ({"꺼져": {"category": "[Threat]", "match": "word_end"}}, "UPPER_CASE"),
        ({"꺼져": {"category": 5, "match": "word_end"}}, "UPPER_CASE"),
        ({"꺼져": "THREAT"}, "UPPER_CASE"),
        # 빈 항목은 모든 자리에 태그를 끼운다.
        ({"": "[PROFANITY]"}, "must not be empty"),
    ],
)
def test_cleaner_rejects_malformed_profanity_entry(tmp_path, tmp_synonyms, data, message):
    path = tmp_path / "profanity_bad.json"
    path.write_text(json.dumps(data, ensure_ascii=False))
    with pytest.raises(ValueError, match=message):
        ReviewCleaner(synonyms_path=tmp_synonyms, profanity_path=str(path))


@pytest.mark.parametrize(
    ('text', 'expected'),
    [
        ('어플이 꺼져요', '앱이 꺼져요'),
        ('걍꺼져 ㅗ', '걍[THREAT] ㅗ'),
        ('ai상담사 좀 꺼져라', 'ai상담사 좀 [THREAT]'),
        ('고쳐주세요', '고쳐주세요'),
        ('고쳐 주세요', '고쳐 주세요'),
        ('점검을 4시간이나 쳐 해', '점검을 4시간이나 [PROFANITY] 해'),
    ],
)
def test_shipped_profanity_dictionary_matches_issue_92_cases(text, expected):
    # 배포되는 사전 자체를 검사한다. 위 시험들은 임시 사전을 쓰므로 사전 항목의 모드가
    # 바뀌면 잡지 못한다. 짧은 항목을 더하거나 모드를 바꾸면 여기에 사례를 더한다.
    cleaner = ReviewCleaner(synonyms_path=SYNONYMS_PATH, profanity_path=PROFANITY_PATH)
    assert cleaner.clean(text) == expected


@pytest.mark.parametrize(
    ('text', 'expected'),
    [
        # 말줄임표는 정규화에서 '..'로 펴져(#110) 어절을 나눈다. 그래서 뒤에 붙은 '꺼져'도
        # 어절 끝이 되어 '앱이 꺼져'와 같은 알려진 한계에 걸린다.
        ('앱이 자꾸 꺼져\u2026진짜 짜증', '앱이 자꾸 [THREAT]..진짜 짜증'),
        ('점검을 4시간이나 쳐\u2026해', '점검을 4시간이나 [PROFANITY]..해'),
        # 항목 안에 끼운 기호는 '씨.발'처럼 잡지 않는다.
        ('씨\u2026발 앱', '씨..발 앱'),
    ],
)
def test_shipped_profanity_dictionary_after_ellipsis(text, expected):
    cleaner = ReviewCleaner(synonyms_path=SYNONYMS_PATH, profanity_path=PROFANITY_PATH)
    assert cleaner.clean(text) == expected


# ========================================
# Bronze 로더 / Silver 라이터 / Pipeline
# ========================================


def _make_bronze_storage(table: pa.Table):
    mock = MagicMock()
    mock.list_objects.return_value = [
        'bronze/app_reviews/year=2026/month=03/data.parquet'
    ]
    mock.get_parquet.return_value = table
    return mock


# --- load_bronze_parquet ---

def test_load_bronze_returns_rows():
    sample = pa.table({
        'review_id': ['r1', 'r2'],
        'app_id': ['app1', 'app1'],
        'platform_review_id': ['p1', 'p2'],
        'review_text': ['좋아요', '별로'],
    })
    mock_storage = _make_bronze_storage(sample)
    rows = load_bronze_parquet(mock_storage, target_date=date(2026, 3, 4))
    assert len(rows) == 2
    assert rows[0]['review_id'] == 'r1'


def test_load_bronze_calls_correct_prefix():
    mock_storage = MagicMock()
    mock_storage.list_objects.return_value = []
    load_bronze_parquet(mock_storage, target_date=date(2026, 3, 4))
    prefix = mock_storage.list_objects.call_args[0][0]
    assert 'year=2026' in prefix
    assert 'month=03' in prefix


# --- write_silver_parquet ---

def test_write_silver_correct_key():
    mock_storage = MagicMock()
    records = [{'review_id': 'r1', 'platform_review_id': 'p1', 'refined_text': 'clean'}]
    write_silver_parquet(mock_storage, 'app_001', date(2026, 3, 4), records)
    key = mock_storage.put_parquet.call_args[0][0]
    assert key == 'silver/reviews/app_id=app_001/dt=2026-03-04/refined.parquet'


def test_write_silver_table_columns():
    mock_storage = MagicMock()
    records = [{'review_id': 'r1', 'platform_review_id': 'p1', 'refined_text': 'clean'}]
    write_silver_parquet(mock_storage, 'app_001', date(2026, 3, 4), records)
    table = mock_storage.put_parquet.call_args[0][1]
    assert 'review_id' in table.column_names
    assert 'platform_review_id' in table.column_names
    assert 'refined_text' in table.column_names


# --- ReviewCleaningPipeline ---

@pytest.fixture
def pipeline(tmp_path):
    review_id_1 = str(uuid7())
    review_id_2 = str(uuid7())
    synonyms = {"게좌이체": "계좌이체"}
    profanity = ["욕설1"]
    (tmp_path / "synonyms.json").write_text(json.dumps(synonyms, ensure_ascii=False))
    (tmp_path / "profanity.json").write_text(json.dumps(profanity, ensure_ascii=False))

    bronze = pa.table({
        'review_id': [review_id_1, review_id_2],
        'app_id': ['app_001', 'app_001'],
        'platform_review_id': ['p1', 'p2'],
        'review_text': ['게좌이체 안 돼요 😊ㅋㅋㅋ', '욕설1 진짜 별로'],
    })
    mock_storage = _make_bronze_storage(bronze)
    mock_db = MagicMock()
    mock_db.get_session.return_value = MagicMock()

    return ReviewCleaningPipeline(
        storage=mock_storage,
        db_connector=mock_db,
        synonyms_path=str(tmp_path / "synonyms.json"),
        profanity_path=str(tmp_path / "profanity.json"),
    ), mock_storage


def test_pipeline_writes_silver(pipeline):
    p, mock_storage = pipeline
    p.run(target_date=date(2026, 3, 4))
    mock_storage.put_parquet.assert_called_once()
    key = mock_storage.put_parquet.call_args[0][0]
    assert 'app_id=app_001' in key
    assert 'dt=2026-03-04' in key


def test_pipeline_applies_cleansing(pipeline):
    p, mock_storage = pipeline
    p.run(target_date=date(2026, 3, 4))
    table = mock_storage.put_parquet.call_args[0][1]
    texts = table.column('refined_text').to_pylist()
    assert any('계좌이체' in t for t in texts)
    assert not any('😊' in t for t in texts)
    assert any('[SLANG]' in t for t in texts)


def test_pipeline_returns_stats(pipeline):
    p, _ = pipeline
    result = p.run(target_date=date(2026, 3, 4))
    assert result['processed'] == 2
    assert result['skipped'] == 0
    assert 'elapsed_sec' in result


def test_cleaner_email_pii_before_special_char_removal(tmp_synonyms, tmp_profanity):
    """이메일 PII 마스킹이 특수문자 제거 전에 적용되어야 한다."""
    cleaner = ReviewCleaner(synonyms_path=tmp_synonyms, profanity_path=tmp_profanity)
    result = cleaner.clean('문의: user@example.com 으로 연락주세요')
    assert '[EMAIL]' in result
    assert 'user@example.com' not in result
    assert '@' not in result  # @ 제거됨 (마스킹 후 special char 제거)


def test_pipeline_skipped_rows_not_updated_to_cleaned(tmp_path):
    """빈 텍스트 행은 DB CLEANED 업데이트에서 제외된다."""
    synonyms = {}
    profanity = []
    (tmp_path / "synonyms.json").write_text(json.dumps(synonyms))
    (tmp_path / "profanity.json").write_text(json.dumps(profanity))
    review_id_1 = str(uuid7())
    review_id_2 = str(uuid7())

    # 2개 중 1개가 빈 텍스트
    bronze = pa.table({
        'review_id': [review_id_1, review_id_2],
        'app_id': ['app1', 'app1'],
        'platform_review_id': ['p1', 'p2'],
        'review_text': ['좋은 앱', ''],  # r2 는 빈 텍스트
    })
    mock_storage = _make_bronze_storage(bronze)
    mock_db = MagicMock()
    mock_session = MagicMock()
    mock_db.get_session.return_value = mock_session

    p = ReviewCleaningPipeline(
        storage=mock_storage,
        db_connector=mock_db,
        synonyms_path=str(tmp_path / "synonyms.json"),
        profanity_path=str(tmp_path / "profanity.json"),
    )
    result = p.run(target_date=date(2026, 3, 4))

    assert result['processed'] == 1
    assert result['skipped'] == 1

    # DB 세션이 커밋됐다는 것은 r1만 처리됐다는 것
    mock_session.commit.assert_called_once()


def test_pipeline_marks_failed_row_and_continues(tmp_path):
    """정제 중 특정 row가 실패해도 해당 row만 FAILED 처리하고 나머지는 계속 처리한다."""
    synonyms = {}
    profanity = []
    (tmp_path / "synonyms.json").write_text(json.dumps(synonyms))
    (tmp_path / "profanity.json").write_text(json.dumps(profanity))

    failed_review_id = str(uuid7())
    ok_review_id = str(uuid7())
    bronze = pa.table({
        'review_id': [failed_review_id, ok_review_id],
        'app_id': ['app1', 'app1'],
        'platform_review_id': ['p1', 'p2'],
        'review_text': ['실패할 리뷰', '정상 리뷰'],
    })
    mock_storage = _make_bronze_storage(bronze)
    mock_db = MagicMock()
    mock_db.get_session.return_value = MagicMock()

    p = ReviewCleaningPipeline(
        storage=mock_storage,
        db_connector=mock_db,
        synonyms_path=str(tmp_path / "synonyms.json"),
        profanity_path=str(tmp_path / "profanity.json"),
    )
    p.cleaner.clean = MagicMock(side_effect=[RuntimeError("cleanse boom"), "정상 리뷰"])
    p._mark_review_failed = MagicMock()

    result = p.run(target_date=date(2026, 3, 4))

    assert result['processed'] == 1
    assert result['skipped'] == 0
    p._mark_review_failed.assert_called_once()
    args = p._mark_review_failed.call_args.args
    assert args[0] == failed_review_id
    assert "RuntimeError: cleanse boom" in args[1]

    table = mock_storage.put_parquet.call_args[0][1]
    assert table.column('review_id').to_pylist() == [ok_review_id]


def test_mark_review_failed_updates_master_index(tmp_path):
    """row-level cleanse 실패는 review_master_index의 FAILED 상태와 retry_count에 기록된다."""
    synonyms = {}
    profanity = []
    (tmp_path / "synonyms.json").write_text(json.dumps(synonyms))
    (tmp_path / "profanity.json").write_text(json.dumps(profanity))

    mock_db = MagicMock()
    mock_session = MagicMock()
    mock_db.get_session.return_value = mock_session
    record = SimpleNamespace(
        processing_status=ProcessingStatusType.RAW,
        error_message=None,
        retry_count=2,
    )
    mock_session.get.return_value = record

    p = ReviewCleaningPipeline(
        storage=MagicMock(),
        db_connector=mock_db,
        synonyms_path=str(tmp_path / "synonyms.json"),
        profanity_path=str(tmp_path / "profanity.json"),
    )
    review_id = str(uuid7())

    p._mark_review_failed(review_id, "Cleanse failed: RuntimeError: cleanse boom")

    assert record.processing_status == ProcessingStatusType.FAILED
    assert record.error_message == "Cleanse failed: RuntimeError: cleanse boom"
    assert record.retry_count == 3
    mock_session.commit.assert_called_once()
    mock_session.close.assert_called_once()


def test_mark_review_failed_ignores_already_processed_review(tmp_path):
    """이미 처리된 리뷰는 cleanse 실패로 상태를 변경하지 않는다."""
    synonyms = {}
    profanity = []
    (tmp_path / "synonyms.json").write_text(json.dumps(synonyms))
    (tmp_path / "profanity.json").write_text(json.dumps(profanity))

    mock_db = MagicMock()
    mock_session = MagicMock()
    mock_db.get_session.return_value = mock_session
    record = SimpleNamespace(
        processing_status=ProcessingStatusType.ANALYZED,
        error_message="gold analyze failed",
        retry_count=4,
    )
    mock_session.get.return_value = record

    p = ReviewCleaningPipeline(
        storage=MagicMock(),
        db_connector=mock_db,
        synonyms_path=str(tmp_path / "synonyms.json"),
        profanity_path=str(tmp_path / "profanity.json"),
    )

    p._mark_review_failed(str(uuid7()), "Cleanse failed: RuntimeError: cleanse boom")

    assert record.processing_status == ProcessingStatusType.ANALYZED
    assert record.error_message == "gold analyze failed"
    assert record.retry_count == 4
    mock_session.commit.assert_not_called()
    mock_session.close.assert_called_once()


def test_mark_review_failed_ignores_non_cleanse_failed_review(tmp_path):
    """다른 단계에서 FAILED 된 리뷰는 cleanse 실패로 덮어쓰지 않는다."""
    synonyms = {}
    profanity = []
    (tmp_path / "synonyms.json").write_text(json.dumps(synonyms))
    (tmp_path / "profanity.json").write_text(json.dumps(profanity))

    mock_db = MagicMock()
    mock_session = MagicMock()
    mock_db.get_session.return_value = mock_session
    record = SimpleNamespace(
        processing_status=ProcessingStatusType.FAILED,
        error_message="gold analyze failed",
        retry_count=4,
    )
    mock_session.get.return_value = record

    p = ReviewCleaningPipeline(
        storage=MagicMock(),
        db_connector=mock_db,
        synonyms_path=str(tmp_path / "synonyms.json"),
        profanity_path=str(tmp_path / "profanity.json"),
    )

    p._mark_review_failed(str(uuid7()), "Cleanse failed: RuntimeError: cleanse boom")

    assert record.processing_status == ProcessingStatusType.FAILED
    assert record.error_message == "gold analyze failed"
    assert record.retry_count == 4
    mock_session.commit.assert_not_called()
    mock_session.close.assert_called_once()


def test_mark_review_failed_rejects_invalid_review_id(tmp_path):
    """유효하지 않은 review_id는 실패 추적 누락으로 이어지지 않도록 예외를 발생시킨다."""
    synonyms = {}
    profanity = []
    (tmp_path / "synonyms.json").write_text(json.dumps(synonyms))
    (tmp_path / "profanity.json").write_text(json.dumps(profanity))

    mock_db = MagicMock()
    p = ReviewCleaningPipeline(
        storage=MagicMock(),
        db_connector=mock_db,
        synonyms_path=str(tmp_path / "synonyms.json"),
        profanity_path=str(tmp_path / "profanity.json"),
    )

    with pytest.raises(ValueError, match="Invalid review_id"):
        p._mark_review_failed("not-a-uuid", "Cleanse failed: RuntimeError: boom")

    mock_db.get_session.assert_not_called()


def test_mark_review_failed_raises_when_master_index_missing(tmp_path):
    """master index row가 없으면 실패 추적 실패를 호출자에게 노출한다."""
    synonyms = {}
    profanity = []
    (tmp_path / "synonyms.json").write_text(json.dumps(synonyms))
    (tmp_path / "profanity.json").write_text(json.dumps(profanity))

    mock_db = MagicMock()
    mock_session = MagicMock()
    mock_session.get.return_value = None
    mock_db.get_session.return_value = mock_session
    p = ReviewCleaningPipeline(
        storage=MagicMock(),
        db_connector=mock_db,
        synonyms_path=str(tmp_path / "synonyms.json"),
        profanity_path=str(tmp_path / "profanity.json"),
    )

    with pytest.raises(LookupError, match="ReviewMasterIndex not found"):
        p._mark_review_failed(str(uuid7()), "Cleanse failed: RuntimeError: boom")

    mock_session.rollback.assert_called_once()
    mock_session.commit.assert_not_called()
    mock_session.close.assert_called_once()


def test_mark_review_failed_reraises_db_failure(tmp_path):
    """DB 기록 실패는 rollback 후 다시 발생시켜 운영자가 감지할 수 있게 한다."""
    synonyms = {}
    profanity = []
    (tmp_path / "synonyms.json").write_text(json.dumps(synonyms))
    (tmp_path / "profanity.json").write_text(json.dumps(profanity))

    mock_db = MagicMock()
    mock_session = MagicMock()
    mock_session.get.return_value = SimpleNamespace(
        processing_status=ProcessingStatusType.RAW,
        error_message=None,
        retry_count=0,
    )
    mock_session.commit.side_effect = RuntimeError("db down")
    mock_db.get_session.return_value = mock_session
    p = ReviewCleaningPipeline(
        storage=MagicMock(),
        db_connector=mock_db,
        synonyms_path=str(tmp_path / "synonyms.json"),
        profanity_path=str(tmp_path / "profanity.json"),
    )

    with pytest.raises(RuntimeError, match="db down"):
        p._mark_review_failed(str(uuid7()), "Cleanse failed: RuntimeError: boom")

    mock_session.rollback.assert_called_once()
    mock_session.close.assert_called_once()


def test_pipeline_surfaces_failure_tracking_error(tmp_path):
    """row 실패를 master index에 기록하지 못하면 파이프라인 실패로 노출한다."""
    synonyms = {}
    profanity = []
    (tmp_path / "synonyms.json").write_text(json.dumps(synonyms))
    (tmp_path / "profanity.json").write_text(json.dumps(profanity))

    review_id = str(uuid7())
    bronze = pa.table({
        'review_id': [review_id],
        'app_id': ['app1'],
        'platform_review_id': ['p1'],
        'review_text': ['실패할 리뷰'],
    })
    mock_storage = _make_bronze_storage(bronze)
    mock_db = MagicMock()
    mock_db.get_session.return_value = MagicMock()

    p = ReviewCleaningPipeline(
        storage=mock_storage,
        db_connector=mock_db,
        synonyms_path=str(tmp_path / "synonyms.json"),
        profanity_path=str(tmp_path / "profanity.json"),
    )
    p.cleaner.clean = MagicMock(side_effect=RuntimeError("cleanse boom"))
    p._mark_review_failed = MagicMock(side_effect=RuntimeError("tracking down"))

    with pytest.raises(RuntimeError, match="tracking down"):
        p.run(target_date=date(2026, 3, 4))

    mock_storage.put_parquet.assert_not_called()


def test_update_db_status_recovers_prior_cleanse_failures(tmp_path):
    """성공적으로 재처리된 cleanse 실패 row는 CLEANED로 복구되고 오류 메시지가 지워진다."""
    synonyms = {}
    profanity = []
    (tmp_path / "synonyms.json").write_text(json.dumps(synonyms))
    (tmp_path / "profanity.json").write_text(json.dumps(profanity))

    mock_db = MagicMock()
    mock_session = MagicMock()
    mock_query = MagicMock()
    mock_query.filter.return_value = mock_query
    mock_session.query.return_value = mock_query
    mock_db.get_session.return_value = mock_session
    p = ReviewCleaningPipeline(
        storage=MagicMock(),
        db_connector=mock_db,
        synonyms_path=str(tmp_path / "synonyms.json"),
        profanity_path=str(tmp_path / "profanity.json"),
    )

    p._update_db_status([str(uuid7())])

    status_filter = mock_query.filter.call_args.args[1]
    filter_text = str(
        status_filter.compile(compile_kwargs={"literal_binds": True})
    )
    update_values = mock_query.update.call_args.args[0]
    assert mock_query.filter.called
    assert "Cleanse failed" in filter_text
    assert update_values["processing_status"] == ProcessingStatusType.CLEANED
    assert update_values["error_message"] is None
    mock_session.commit.assert_called_once()


def test_orphan_rows_error_names_rows_of_every_app_up_to_the_cap():
    """The rows are named across app groups in order, at most _ORPHANS_NAMED of them."""
    from src.processing.cleanse import _ORPHANS_NAMED, _orphan_rows_error

    orphans_by_app = {
        'app_a': [{'platform_review_id': f'a{n}', 'review_id': f'ra{n}'} for n in range(_ORPHANS_NAMED - 1)],
        'app_b': [{'platform_review_id': f'b{n}', 'review_id': f'rb{n}'} for n in range(3)],
    }
    message = str(_orphan_rows_error(orphans_by_app))

    assert message.startswith(f'{_ORPHANS_NAMED + 2} Bronze rows in 2 app groups ')
    assert 'app_id=app_a platform_review_id=a0 review_id=ra0' in message
    assert 'app_id=app_b platform_review_id=b0 review_id=rb0' in message
    assert 'review_id=rb1' not in message and 'review_id=rb2' not in message
    assert message.endswith(' and 2 more')


# ========================================
# Silver 두 갈래 텍스트 빌더 (재설계 S1)
# ========================================
# 위 시험들은 고치지 않는다: refined_text 는 계속 ReviewCleaner.clean() 이 만든다.

from src.processing.cleanse import (  # noqa: E402
    SILVER_VERSION,
    build_display_text,
    build_model_input_text,
)


@pytest.mark.parametrize(
    'text',
    [
        '1~2번 기다렸는데 안 돼요',
        '23:55분에 이체했어요',
        '로그인(인증)이 계속 실패',
        '앱이 또 멈춰요 😡',
        'ㅋㅋㅋㅋ 이게 은행 앱?',
        '안..돼요!!',
    ],
)
def test_build_model_input_text_keeps_what_clean_would_remove(text):
    assert build_model_input_text(text) == text


@pytest.mark.parametrize(
    ('text', 'expected'),
    [
        ('연락처 010-1234-5678 로 주세요', '연락처 [TEL] 로 주세요'),
        ('문의: user@example.com 으로', '문의: [EMAIL] 으로'),
        ('계좌 123-456-789012 입금 안 됨', '계좌 [ACC] 입금 안 됨'),
        ('계좌 1234567890123 확인', '계좌 [ACC] 확인'),
    ],
)
def test_build_model_input_text_masks_pii(text, expected):
    assert build_model_input_text(text) == expected


def test_build_model_input_text_normalizes_and_strips_only():
    # 전각->반각과 NFC(정규화), 앞뒤 공백 제거. 가운데 공백과 줄바꿈은 그대로 둔다.
    decomposed = unicodedata.normalize('NFD', '이체')
    assert build_model_input_text(f'  ＡＴＭ {decomposed}  안 됨\n두 줄  ') == 'ATM 이체  안 됨\n두 줄'
    assert build_model_input_text('') == ''
    assert build_model_input_text(' \t\n　') == ''


def test_build_model_input_text_does_not_mask_profanity():
    # 배포 사전의 항목이 있어도 모델 입력은 가리지 않는다. 표시용만 가린다.
    text = '점검을 4시간이나 쳐 해 걍꺼져 ㅅㅂ'
    assert build_model_input_text(text) == text
    assert build_display_text(text) != text


def test_build_model_input_text_is_not_reviewcleaner_clean():
    # clean() 은 특수문자 제거로 '~'를 지운다. 모델 입력이 clean() 을 쓰지 않는 이유다.
    cleaner = ReviewCleaner(synonyms_path=SYNONYMS_PATH, profanity_path=PROFANITY_PATH)
    assert cleaner.clean('1~2번') == '12번'
    assert build_model_input_text('1~2번') == '1~2번'


@pytest.mark.parametrize(
    ('text', 'expected'),
    [
        # word_end
        ('걍꺼져 ㅗ', '걍[THREAT] ㅗ'),
        ('앱이 꺼져요', '앱이 꺼져요'),
        # word
        ('4시간이나 쳐 해', '4시간이나 [PROFANITY] 해'),
        ('고쳐주세요', '고쳐주세요'),
        # substring
        ('이런병신같은앱', '이런[PROFANITY]같은앱'),
        ('ㅅㅂa 3G병신', 'ㅅㅂa 3G병신'),
        ('TLQKF 앱', '[PROFANITY] 앱'),
        # 모델 입력에서 남긴 기호·이모지·반복은 표시용에서도 남는다.
        ('1~2번 ㅋㅋㅋㅋ 😡 ㅉㅉ', '1~2번 ㅋㅋㅋㅋ 😡 [CONTEMPT]'),
    ],
)
def test_build_display_text_masks_profanity_with_the_92_modes(tmp_profanity_modes, text, expected):
    assert build_display_text(text, tmp_profanity_modes) == expected


def test_build_display_text_uses_the_shipped_dictionary_by_default():
    cleaner = ReviewCleaner(synonyms_path=SYNONYMS_PATH, profanity_path=PROFANITY_PATH)
    text = '점검을 4시간이나 쳐 해'
    assert build_display_text(text) == build_display_text(text, PROFANITY_PATH) == '점검을 4시간이나 [PROFANITY] 해'
    assert cleaner.clean(text) == build_display_text(text)


SILVER_SAMPLES = [
    '',
    '1~2번 기다렸는데 010-1234-5678 로 연락 ㅋㅋㅋㅋ 😡',
    '계좌 123-456-789012 / user@example.com 걍꺼져 ㅅㅂ',
    '0101234567899999999999 길게 붙은 숫자',
    '  ＡＴＭ 점검… 4시간이나 쳐 해  ',
    'İstanbul 지점 앱 로그인(인증) 오류',
]


@pytest.mark.parametrize('text', SILVER_SAMPLES)
def test_silver_builders_are_idempotent(tmp_profanity_modes, text):
    model_input_text = build_model_input_text(text)
    assert build_model_input_text(model_input_text) == model_input_text
    for path in (PROFANITY_PATH, tmp_profanity_modes):
        display_text = build_display_text(model_input_text, path)
        assert build_display_text(display_text, path) == display_text


def test_silver_builders_keep_text_around_dotted_capital_i(tmp_profanity_modes):
    # İ(U+0130) 는 소문자로 바꾸면 두 글자가 된다. 그래도 빌더가 깨지지 않고 나머지를 그대로 둔다.
    text = 'İ 지점 İİ 010-1234-5678 걍꺼져 İ'
    model_input_text = build_model_input_text(text)
    assert model_input_text == 'İ 지점 İİ [TEL] 걍꺼져 İ'
    assert build_display_text(model_input_text, tmp_profanity_modes) == 'İ 지점 İİ [TEL] 걍[THREAT] İ'
    assert build_display_text(model_input_text) == 'İ 지점 İİ [TEL] 걍[THREAT] İ'


def test_silver_version_is_one_non_empty_constant():
    assert isinstance(SILVER_VERSION, str) and SILVER_VERSION.strip() == SILVER_VERSION != ''
