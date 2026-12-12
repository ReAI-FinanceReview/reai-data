# -*- coding: utf-8 -*-
"""Bronze-to-Silver Review Cleansing Pipeline.

Issue #14: Implement Review Data Cleansing Pipeline (Bronze to Silver)
"""
from collections import defaultdict
from datetime import date as DateType
from functools import lru_cache
import json
from pathlib import Path
import re
import time
from typing import Any, Dict, List
import unicodedata
from uuid import UUID

import emoji
from flashtext import KeywordProcessor
import pyarrow as pa

from src.gold.skip import SKIP_EMPTY, AnalysisSkipped
from src.utils.logger import get_logger
from src.utils.oci_storage_client import OCIStorageClient


# 정제 사전 경로. 정제기를 구동하는 쪽(scripts/cleanse_reviews.py, 파이프라인
# cleanse 단계)이 각자 경로를 들고 있으면 한쪽만 옮겼을 때 조용히 갈라진다.
_DICTIONARY_DIR = Path(__file__).resolve().parents[2] / 'config' / 'dictionaries'
SYNONYMS_PATH = str(_DICTIONARY_DIR / 'synonyms.json')
PROFANITY_PATH = str(_DICTIONARY_DIR / 'profanity.json')


# =========================================================
# 순수 텍스트 정제 함수 (Pure functions)
# =========================================================

# 전각 ASCII(U+FF01~U+FF5E) -> 반각, 전각 공백 -> 일반 공백.
# NFKC가 해주던 변환 중 필요한 것만 명시적으로 옮겨온 표다.
_FULLWIDTH_TO_ASCII = {code: code - 0xFEE0 for code in range(0xFF01, 0xFF5F)}
_FULLWIDTH_TO_ASCII[0x3000] = 0x20

# NFKC가 펴 주던 기호 가운데 remove_special_chars 가 통째로 지우던 것만 옮겨온 표다 (#110).
# - 말줄임표류(U+2024~U+2026): 지우면 앞뒤 어절이 붙는다('뜨고…여러모로' -> '뜨고여러모로').
# - 단위기호(CJK 호환 U+3380~U+33DF, ℃, ℉): 지우면 숫자 뒤 단위가 사라진다('500㎏' -> '500').
# 원문자(①)와 괄호 문자(㈜)는 옮기지 않는다. ①은 \w 라 지금도 남고, ㈜를 '(주)'로 펴면
# 괄호가 지워진 뒤 '주'가 뒤 이름에 붙는다. 같은 이유로 나눗셈 빗금(U+2215)으로 펴지는
# 분수 단위 7개(㎧ 'm∕s', ㏆ 'C∕kg' 등)도 뺀다. 빗금이 지워지면 다른 단위가 된다('10㎧' -> '10ms').
_NFKC_SYMBOLS = {
    code: unicodedata.normalize('NFKC', chr(code))
    for code in (*range(0x2024, 0x2027), 0x2103, 0x2109, *range(0x3380, 0x33E0))
    if '\u2215' not in unicodedata.normalize('NFKC', chr(code))
}
_COMPAT_TO_TEXT = {**_FULLWIDTH_TO_ASCII, **_NFKC_SYMBOLS}


def normalize_unicode(text: str) -> str:
    """전각->반각과 일부 호환 기호 변환 후 NFC 정규화: 한글 음절 결합 + 호환 자모 보존.

    NFKC를 쓰면 호환 자모가 초성으로 바뀐다(ㅅ U+3145 -> ᄉ U+1109). 그러면 'ㅅㅂ'
    같은 초성 욕설이 사전과 매칭되지 않고 형태소 분석도 깨진다. NFC는 그 매핑을
    하지 않으므로 초성 표기가 원형 그대로 남는다. 다만 NFC는 전각->반각과 말줄임표,
    단위기호 펴기도 하지 않으므로, 그 변환만 _COMPAT_TO_TEXT 로 따로 적용한다.
    """
    if not text:
        return text
    return unicodedata.normalize('NFC', text.translate(_COMPAT_TO_TEXT))


def remove_emojis(text: str) -> str:
    """모든 이모지를 제거한다."""
    if not text:
        return text
    return emoji.replace_emoji(text, replace='')


def reduce_repeated_chars(text: str) -> str:
    """동일 문자 3회 이상 연속 반복을 최대 2개로 축약한다."""
    if not text:
        return text
    return re.sub(r'(.)\1{2,}', r'\1\1', text)


def remove_special_chars(text: str) -> str:
    """문장부호(!?.,)와 PII 플레이스홀더 괄호([])를 제외한 특수기호를 제거한다."""
    if not text:
        return text
    return re.sub(r'[^\w\s!?.,\[\]]', '', text)


def normalize_whitespace(text: str) -> str:
    """연속 공백·탭·줄바꿈을 단일 공백으로 정규화한다."""
    if not text:
        return text
    return re.sub(r'\s+', ' ', text)


# 두 형식 모두 앞뒤에 숫자만 없으면 된다. \b 를 쓰면 한글이나 펼친 단위(㎏ -> kg)가 붙은
# 계좌번호를 놓쳐 숫자가 그대로 남는다('123-456-789012kg').
_ACCOUNT_PATTERN = re.compile(
    r'(?<!\d)\d{10,14}(?!\d)'
    r'|(?<!\d)\d{3,6}-\d{2,6}-\d{3,6}(?!\d)'
)
_PHONE_PATTERN = re.compile(
    r'01[016789][-\s.]?\d{3,4}[-\s.]?\d{4}'
)
_EMAIL_PATTERN = re.compile(
    r'[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}'
)


def mask_pii(text: str) -> str:
    """계좌번호, 전화번호, 이메일을 마스킹한다."""
    if not text:
        return text
    text = _EMAIL_PATTERN.sub('[EMAIL]', text)
    text = _PHONE_PATTERN.sub('[TEL]', text)
    text = _ACCOUNT_PATTERN.sub('[ACC]', text)
    return text


# 비속어 사전 항목의 매칭 모드 (#92). 값이 문자열이면 substring, 객체면
# {"category": "[TAG]", "match": "<모드>"}. 모드마다 항목 앞뒤에 요구하는 경계다.
# 어절 경계는 앞 단계(유니코드 정규화, 특수문자 제거)를 거친 텍스트에서 정해진다
# (예: '꺼져…진짜'는 말줄임표가 '..'로 펴져 '꺼져'가 어절 끝이 된다).
# 대소문자는 이전에 쓰던 flashtext 처럼 무시한다.
# - substring: 앞뒤에 ASCII 영숫자·_만 없으면 어절 안 어디서든 치환한다. flashtext 의
#   기본 경계와 같다(flashtext 는 한글을 경계로 보지 않아 한글 항목은 부분 문자열로
#   매칭됐다).
# - word: 독립 어절일 때만 치환한다('쳐 해'는 치환, '고쳐주세요'는 아님).
# - word_end: 어절 끝에 올 때만 치환하고 앞에는 무엇이 붙어도 된다('걍꺼져'는 치환,
#   '꺼져요'는 아님).
_PROFANITY_BOUNDARIES = {
    'substring': (r'(?<![0-9A-Za-z_])', r'(?![0-9A-Za-z_])'),
    'word': (r'(?<!\w)', r'(?!\w)'),
    'word_end': ('', r'(?!\w)'),
}
# 태그는 Gold ABSA 의 스킵 검사가 지우는 모양(대괄호 안 대문자와 _)이어야 한다.
_PROFANITY_TAG = re.compile(r'\[[A-Z_]+\]')


def _load_profanity_rules(path: str):
    """비속어 사전을 (정규식, 그룹 번호순 태그) 로 읽는다. 항목이 없으면 (None, [])."""
    with open(path, 'r', encoding='utf-8') as f:
        data = json.load(f)
    # dict 형식: {"비속어": "[CATEGORY]" 또는 {"category": ..., "match": ...}, ...}
    # list 형식: ["비속어", ...] — 하위 호환으로 [SLANG] 사용
    if not isinstance(data, dict):
        data = {word: '[SLANG]' for word in data}
    alternatives = []
    # 사전을 잘못 고치면 조용히 다르게 정제하지 않고 적재 때 실패한다.
    for word, value in data.items():
        if not word:
            raise ValueError('profanity entry must not be empty')
        if isinstance(value, str):
            category, match = value, 'substring'
        elif isinstance(value, dict) and value.keys() == {'category', 'match'}:
            category, match = value['category'], value['match']
        else:
            raise ValueError(
                f'profanity entry {word!r}: value must be a tag or an object with exactly '
                f'"category" and "match", got {value!r}'
            )
        if not isinstance(category, str) or not _PROFANITY_TAG.fullmatch(category):
            raise ValueError(
                f'profanity entry {word!r}: tag {category!r} is not shaped like [UPPER_CASE]'
            )
        if match not in _PROFANITY_BOUNDARIES:
            raise ValueError(f'profanity entry {word!r}: unknown match mode {match!r}')
        before, after = _PROFANITY_BOUNDARIES[match]
        alternatives.append((word, before + re.escape(word) + after, category))
    if not alternatives:
        return None, []
    # 한 위치에서는 가장 긴 항목이 먼저 맞도록 길이 내림차순으로 엮는다.
    alternatives.sort(key=lambda item: len(item[0]), reverse=True)
    # 항목마다 그룹을 하나 두고, 맞은 그룹 번호로 태그를 찾는다. 대소문자를 무시하면
    # 맞은 원문('aſs')이 항목('ass')과 달라 원문으로는 태그를 찾을 수 없다.
    regex = re.compile(
        '|'.join(f'({pattern})' for _, pattern, _ in alternatives), re.IGNORECASE
    )
    return regex, [category for _, _, category in alternatives]


def _apply_profanity_rules(text: str, pattern, tags) -> str:
    if pattern is None:
        return text
    return pattern.sub(lambda m: tags[m.lastindex - 1], text)


# =========================================================
# Silver 두 갈래 텍스트 (재설계 S1, 요구 #8 #9 #10)
# =========================================================

# model_input_text / display_text 를 만든 빌더의 판. 두 빌더, 키워드 정규화
# (src/processing/morph.py 의 normalize_keyword)나 그들이 읽는 사전(PROFANITY_PATH,
# SYNONYMS_PATH)을 바꾸면 결과가 달라지므로 이 값을 올린다. 그러면 백필
# (src/processing/silver_backfill.py)이 이전 판 행을 다시 만들고, Gold v2 분석 키의
# 접미사(s<판>)도 바뀐다. 파이프라인, 백필, Gold v2 가 모두 이 상수 하나를 쓴다.
SILVER_VERSION = '1'


def build_model_input_text(raw: str) -> str:
    """외부 LLM 에 보낼 텍스트: 유니코드 정규화와 PII 마스킹만 하고 앞뒤 공백을 걷는다.

    ReviewCleaner.clean() 과 달리 특수문자, 이모지, 반복 문자, 동의어를 건드리지 않는다
    (예: '1~2번', '23:55분', '로그인(인증)', 'ㅋㅋㅋㅋ' 가 그대로 남는다). 비속어도 가리지 않는다.
    빈 텍스트나 공백뿐인 텍스트는 '' 이 된다.
    """
    return mask_pii(normalize_unicode(raw or '')).strip()


@lru_cache(maxsize=None)
def _cached_profanity_rules(profanity_path: str):
    return _load_profanity_rules(profanity_path)


def build_display_text(model_input_text: str, profanity_path: str = PROFANITY_PATH) -> str:
    """표시용 텍스트: model_input_text 의 비속어를 ReviewCleaner 와 같은 사전·경계 모드(#92)로 가린다."""
    pattern, tags = _cached_profanity_rules(profanity_path)
    return _apply_profanity_rules(model_input_text, pattern, tags)


# =========================================================
# ReviewCleaner: 8-step 정제 파이프라인 클래스
# =========================================================


class ReviewCleaner:
    """텍스트 정제 파이프라인 클래스.

    정제 순서: 유니코드 정규화(NFC) → 이모지 제거 → 반복문자 축약 → PII 마스킹
            특수문자 제거 → 오타 교정 → 비속어 마스킹 → 공백 정규화
    """

    def __init__(self, synonyms_path: str, profanity_path: str):
        self._synonym_processor = self._load_synonyms(synonyms_path)
        self._profanity_pattern, self._profanity_tags = _load_profanity_rules(profanity_path)

    def _load_synonyms(self, path: str) -> KeywordProcessor:
        processor = KeywordProcessor()
        with open(path, 'r', encoding='utf-8') as f:
            data = json.load(f)
        # dict 형식: {"오타": "정답", ...}
        for wrong, correct in data.items():
            processor.add_keyword(wrong, correct)
        return processor

    def _mask_profanity(self, text: str) -> str:
        return _apply_profanity_rules(text, self._profanity_pattern, self._profanity_tags)

    def clean(self, text: str) -> str:
        """텍스트에 전체 정제 파이프라인을 적용한다."""
        if not text:
            return text
        text = normalize_unicode(text)
        text = remove_emojis(text)
        text = reduce_repeated_chars(text)
        text = mask_pii(text)
        text = remove_special_chars(text)
        text = self._synonym_processor.replace_keywords(text)
        text = self._mask_profanity(text)
        text = normalize_whitespace(text)
        return text.strip()


# =========================================================
# Bronze 로더 / Silver 라이터
# =========================================================

logger = get_logger(__name__)


def load_bronze_parquet(
    storage: OCIStorageClient,
    target_date: DateType,
) -> List[Dict[str, Any]]:
    """지정 날짜의 Bronze Parquet을 모두 읽어 dict 리스트로 반환한다.

    Bronze 경로: bronze/app_reviews/year={YYYY}/month={MM}/day={DD}/
    """
    prefix = (
        f"bronze/app_reviews/"
        f"year={target_date.year}/"
        f"month={target_date.month:02d}/"
        f"day={target_date.day:02d}/"
    )
    keys = storage.list_objects(prefix)
    rows: List[Dict[str, Any]] = []
    for key in keys:
        table = storage.get_parquet(key)
        rows.extend(table.to_pylist())
    return rows


def write_silver_parquet(
    storage: OCIStorageClient,
    app_id: str,
    target_date: DateType,
    records: List[Dict[str, Any]],
) -> None:
    """정제된 레코드를 Silver Parquet으로 객체 저장소에 업로드한다 (overwrite).

    Silver 경로: silver/reviews/app_id={app_id}/dt={YYYY-MM-DD}/refined.parquet
    """
    key = (
        f"silver/reviews/"
        f"app_id={app_id}/"
        f"dt={target_date.isoformat()}/"
        f"refined.parquet"
    )
    table = pa.Table.from_pylist(records)
    storage.put_parquet(key, table)


# =========================================================
# ReviewCleaningPipeline
# =========================================================

# cleanse 가 쓰는 Silver 열(model_input_text, display_text, silver_version, source_type)과
# reviews_preprocessed 의 키를 만든 리비전. 쓰기 전에 require_schema() 가 확인한다.
SILVER_SCHEMA_REVISION = '20261215_0004'
SILVER_RUNBOOK = 'docs/silver-dual-text-runbook.md'
# 빈 리뷰(공백뿐 포함)는 재시도해도 같으므로 종결 상태 SKIPPED 로 남긴다 (src/gold/skip.py 규약).
SKIP_EMPTY_MESSAGE = AnalysisSkipped(SKIP_EMPTY).error_message
# 고아 행 오류 메시지에 이름을 적을 최대 행 수
_ORPHANS_NAMED = 20


def _orphan_rows_error(orphans_by_app: Dict[str, List[Dict[str, Any]]]) -> LookupError:
    """앱마다 모은 고아 행을 _ORPHANS_NAMED 개까지 밝히는 오류. 나머지는 개수만 적는다."""
    orphans = [(app_id, record) for app_id, records in orphans_by_app.items() for record in records]
    named = ', '.join(
        f"app_id={app_id} platform_review_id={record['platform_review_id']} "
        f"review_id={record['review_id']}"
        for app_id, record in orphans[:_ORPHANS_NAMED]
    )
    more = f" and {len(orphans) - _ORPHANS_NAMED} more" if len(orphans) > _ORPHANS_NAMED else ''
    return LookupError(
        f"{len(orphans)} Bronze rows in {len(orphans_by_app)} app groups have a review_id that is "
        f"not in review_master_index, so reviews_preprocessed cannot reference it; those app groups "
        f"were not written, the others were: {named}{more}"
    )


def _parse_review_id(value: Any) -> UUID | None:
    """Bronze 행의 review_id 를 UUID 값으로 읽는다. 비었거나 UUID 가 아니면 None 이다."""
    if not value:
        return None
    try:
        return UUID(str(value))
    except ValueError:
        return None


class ReviewCleaningPipeline:
    """Bronze → Silver 정제 파이프라인.

    Args:
        storage: OCIStorageClient 인스턴스
        db_connector: DatabaseConnector 인스턴스
        synonyms_path: 동의어 사전 JSON 경로
        profanity_path: 비속어 목록 JSON 경로
    """

    def __init__(
        self,
        storage: OCIStorageClient,
        db_connector,
        synonyms_path: str,
        profanity_path: str,
    ):
        self.storage = storage
        self.db = db_connector
        self.profanity_path = profanity_path
        self.cleaner = ReviewCleaner(
            synonyms_path=synonyms_path,
            profanity_path=profanity_path,
        )

    def require_schema(self) -> None:
        """DB 가 Silver 열을 만든 리비전(SILVER_SCHEMA_REVISION) 이후인지 확인한다.

        cleanse 단계(src/pipeline/steps.py 의 run_cleanse, scripts/cleanse_reviews.py)가 run() 전에
        부른다. 마이그레이션 전 DB 면 쓰기 전에 `alembic upgrade head` 를 말하는 오류로 멈춘다.
        """
        from src.utils.schema_guard import require_revision

        session = self.db.get_session()
        try:
            require_revision(session, SILVER_SCHEMA_REVISION, runbook=SILVER_RUNBOOK)
        finally:
            session.close()

    def run(self, target_date: DateType) -> Dict[str, Any]:
        """지정 날짜의 Bronze 데이터를 정제하여 Silver에 저장한다.

        리뷰마다 v1 의 refined_text 와 Silver 두 갈래 텍스트(model_input_text, display_text)를
        함께 쓴다. 텍스트가 비었거나 공백뿐인 리뷰는 '' 텍스트의 Silver 행을 쓰고 SKIPPED
        (skip:empty) 로 남긴다. 쓰기 전에 모든 앱 묶음의 review_id 를 한 번에 review_master_index 에서
        찾는다. 없는 id(고아 행)를 가진 앱 묶음은 하나도 쓰지 않고(Silver Parquet, reviews_preprocessed,
        상태 모두 그대로), 나머지 앱 묶음은 쓴 뒤 모든 앱의 고아 행을 밝히는 LookupError 를 낸다.

        Returns:
            dict: {'processed': int, 'skipped': int, 'duplicates_dropped': int,
                   'elapsed_sec': float} — skipped 는 SKIPPED 로 남긴 빈 리뷰 수
        """
        from src.models.review_preprocessed import SOURCE_TYPE_APP_REVIEW

        start = time.time()
        logger.info(f"[CleansePipeline] Start: target_date={target_date}")

        bronze_rows = load_bronze_parquet(self.storage, target_date)
        logger.info(f"  Loaded {len(bronze_rows)} rows from Bronze")
        bronze_rows, duplicates_dropped = self._drop_duplicate_bronze_rows(bronze_rows)

        processed = 0
        skipped = 0
        groups: Dict[str, List[Dict]] = defaultdict(list)
        review_ids_by_app: Dict[str, List[str]] = defaultdict(list)
        empty_review_ids_by_app: Dict[str, List[str]] = defaultdict(list)

        for row in bronze_rows:
            text = row.get('review_text') or ''
            is_empty = not text.strip()
            review_id = row.get('review_id')
            try:
                review_id = row['review_id']
                model_input_text = build_model_input_text(text)
                display_text = build_display_text(model_input_text, self.profanity_path)
                # v1 은 빈 리뷰를 정제하지 않는다. refined_text 는 빈 문자열 대신 None 이다
                # (src/schemas/parquet/review_preprocessed.py 규칙).
                cleaned = None if is_empty else self.cleaner.clean(text)
                app_id = row['app_id']
                platform_review_id = row['platform_review_id']
            except Exception as exc:
                err_msg = f"Cleanse failed: {type(exc).__name__}: {exc}"
                logger.exception(f"  Row cleanse failed: review_id={review_id}")
                if not review_id:
                    raise
                try:
                    self._mark_review_failed(review_id, err_msg)
                except Exception:
                    logger.exception(
                        "  Failed to record row cleanse failure: "
                        f"review_id={review_id}, original_error={err_msg}"
                    )
                    raise
                continue

            groups[app_id].append({
                'review_id': review_id,
                'platform_review_id': platform_review_id,
                'refined_text': cleaned,
                'model_input_text': model_input_text,
                'display_text': display_text,
                'silver_version': SILVER_VERSION,
                'source_type': SOURCE_TYPE_APP_REVIEW,
            })
            if is_empty:
                empty_review_ids_by_app[app_id].append(review_id)
                skipped += 1
            else:
                review_ids_by_app[app_id].append(review_id)
                processed += 1

        orphans_by_app = self._find_rows_missing_from_master_index(groups)
        for app_id, records in groups.items():
            if app_id in orphans_by_app:
                continue  # 고아 행이 있는 앱 묶음은 아무것도 쓰지 않고, 다 쓴 뒤 실패로 알린다
            write_silver_parquet(self.storage, app_id, target_date, records)
            logger.info(f"  Wrote {len(records)} rows → Silver (app_id={app_id})")
            self._update_db_status(
                review_ids_by_app[app_id],
                preprocessed_records=records,
                skipped_review_ids=empty_review_ids_by_app[app_id],
            )
        if orphans_by_app:
            raise _orphan_rows_error(orphans_by_app)

        elapsed = round(time.time() - start, 2)
        logger.info(
            f"[CleansePipeline] Done: processed={processed}, "
            f"skipped={skipped}, duplicates_dropped={duplicates_dropped}, elapsed={elapsed}s"
        )
        return {
            'processed': processed,
            'skipped': skipped,
            'duplicates_dropped': duplicates_dropped,
            'elapsed_sec': elapsed,
        }

    def _drop_duplicate_bronze_rows(
        self,
        bronze_rows: List[Dict[str, Any]],
    ) -> tuple[List[Dict[str, Any]], int]:
        """한 platform_review_id 가 여러 review_id 로 들어 있으면 적재된 사본만 남긴다.

        App Store 크롤이 empty-feed cutoff 로 실패해도 읽은 리뷰는 올리고, Airflow 재시도는
        load_reviews 전에 돈다. 크롤러는 review_master_index 로만 중복을 거르므로 재시도는 같은
        리뷰에 새 uuid7 review_id 를 붙여 같은 날짜 폴더에 객체를 하나 더 올린다
        (BaseCrawler.save_daily_batch). BatchLoader 는 platform_review_id 마다 한 번만 적재하므로
        그중 review_master_index 에 있는 review_id 의 행만 남기고 나머지 사본은 버린다. 어느
        review_id 도 없으면 적재되지 않은 리뷰라 CLEANED 로 표시할 수 없으므로 묶음째 버린다.

        review_id 가 하나뿐인 platform_review_id 는 조회하지 않고 그대로 둔다. review_id 는 UUID 값으로
        비교하므로 표기(대소문자, 중괄호)가 달라도 같은 id 로 본다.

        Returns:
            (남길 행, 버린 행 수)
        """
        review_ids_by_platform_review_id: Dict[str, set[UUID]] = defaultdict(set)
        for row in bronze_rows:
            platform_review_id = row.get('platform_review_id')
            review_id = _parse_review_id(row.get('review_id'))
            if platform_review_id and review_id:
                review_ids_by_platform_review_id[platform_review_id].add(review_id)
        duplicated = {
            platform_review_id: review_ids
            for platform_review_id, review_ids in review_ids_by_platform_review_id.items()
            if len(review_ids) > 1
        }
        if not duplicated:
            return bronze_rows, 0

        from src.models.review_master_index import ReviewMasterIndex

        candidate_review_ids = [
            review_id for review_ids in duplicated.values() for review_id in review_ids
        ]
        session = self.db.get_session()
        try:
            loaded_review_ids = {
                review_id
                for (review_id,) in session.query(ReviewMasterIndex.review_id)
                .filter(ReviewMasterIndex.review_id.in_(candidate_review_ids))
                .all()
            }
        finally:
            session.close()

        kept_rows = [
            row for row in bronze_rows
            if row.get('platform_review_id') not in duplicated
            or _parse_review_id(row.get('review_id')) in loaded_review_ids
        ]
        dropped = len(bronze_rows) - len(kept_rows)
        unloaded = sum(
            1 for review_ids in duplicated.values() if not review_ids & loaded_review_ids
        )
        logger.warning(
            f"  Dropped {dropped} duplicate Bronze rows: {len(duplicated)} platform_review_ids "
            f"had more than one review_id, {unloaded} of them with none in review_master_index"
        )
        return kept_rows, dropped

    def _find_rows_missing_from_master_index(
        self,
        groups: Dict[str, List[Dict[str, Any]]],
    ) -> Dict[str, List[Dict[str, Any]]]:
        """review_master_index 에 없는 review_id 의 Bronze 행을 앱마다 돌려준다(없는 앱은 빠진다).

        reviews_preprocessed.review_id 는 review_master_index 를 참조한다(리비전 20261215_0004).
        그런 고아 행은 적재되지 않은 배치의 신호이므로 조용히 버리지 않는다. FK 오류는 어느 행인지
        말하지 않으므로, 쓰기 전에 모든 앱 묶음의 id 를 한 번에 물어 run() 이 그 앱 묶음을 건너뛰고
        _orphan_rows_error 로 행을 밝히게 한다.
        """
        from sqlalchemy import text as sql_text

        if not groups:
            return {}
        review_ids = [
            str(UUID(str(record['review_id']))) for records in groups.values() for record in records
        ]
        session = self.db.get_session()
        try:
            missing = {
                str(review_id)
                for (review_id,) in session.execute(
                    sql_text(
                        "SELECT b.review_id FROM unnest(CAST(:review_ids AS uuid[])) AS b(review_id) "
                        "WHERE NOT EXISTS (SELECT 1 FROM review_master_index m "
                        "WHERE m.review_id = b.review_id)"
                    ),
                    {'review_ids': review_ids},
                )
            }
        finally:
            session.close()
        orphans_by_app = {
            app_id: [record for record in records if str(UUID(str(record['review_id']))) in missing]
            for app_id, records in groups.items()
        }
        return {app_id: orphans for app_id, orphans in orphans_by_app.items() if orphans}

    def _mark_review_failed(self, review_id: str, error_message: str) -> None:
        """Record a row-level cleanse failure in ReviewMasterIndex.

        Failure tracking is part of the pipeline's correctness contract. If the
        master index row cannot be found or updated, raise so the caller can
        fail the pipeline instead of losing a failed row silently.
        """
        from src.models.review_master_index import ReviewMasterIndex
        from src.models.enums import ProcessingStatusType

        try:
            parsed_review_id = UUID(str(review_id))
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"Invalid review_id for failure tracking: {review_id}"
            ) from exc

        session = self.db.get_session()
        try:
            record = session.get(ReviewMasterIndex, parsed_review_id)
            if record is None:
                raise LookupError(
                    f"ReviewMasterIndex not found for failed review: {review_id}"
                )
            is_prior_cleanse_failure = (
                record.processing_status == ProcessingStatusType.FAILED
                and (record.error_message or "").startswith("Cleanse failed:")
            )
            if record.processing_status == ProcessingStatusType.FAILED and not is_prior_cleanse_failure:
                logger.info(
                    "  Skip cleanse failure overwrite for non-cleanse FAILED review: "
                    f"review_id={review_id}"
                )
                return
            if record.processing_status not in {
                ProcessingStatusType.RAW,
                ProcessingStatusType.FAILED,
            }:
                logger.info(
                    "  Skip cleanse failure overwrite for already-processed review: "
                    f"review_id={review_id}, status={record.processing_status}"
                )
                return
            record.processing_status = ProcessingStatusType.FAILED
            record.error_message = error_message
            record.retry_count = (record.retry_count or 0) + 1
            session.commit()
        except Exception:
            session.rollback()
            logger.exception(f"  Failed to mark review as FAILED: review_id={review_id}")
            raise
        finally:
            session.close()

    def _update_db_status(
        self,
        review_ids: List[str],
        preprocessed_records: List[Dict[str, Any]] | None = None,
        skipped_review_ids: List[str] | None = None,
    ) -> None:
        """reviews_preprocessed 적재 후 ReviewMasterIndex를 CLEANED로 업데이트한다.

        정상 RAW row와 이전 cleanse 단계에서 실패했던 row만 성공 처리한다.
        다른 단계의 FAILED row는 이 단계의 성공으로 복구하지 않는다.
        skipped_review_ids(빈 리뷰)는 같은 조건에서 CLEANED 대신 SKIPPED(skip:empty)로 둔다.
        UPSERT 는 refined_text 와 Silver 열을 함께 덮어쓴다. Silver 키가 없는 레코드는
        세 열이 NULL(아직 안 만듦)로 들어간다.
        """
        from sqlalchemy import func
        from sqlalchemy.dialects.postgresql import insert
        from sqlalchemy import and_, or_
        from src.models.review_master_index import ReviewMasterIndex
        from src.models.review_preprocessed import SOURCE_TYPE_APP_REVIEW, ReviewPreprocessed
        from src.models.enums import ProcessingStatusType

        if not review_ids and not skipped_review_ids:
            return

        parsed_review_ids = [UUID(str(review_id)) for review_id in review_ids]
        parsed_skipped_review_ids = [UUID(str(review_id)) for review_id in skipped_review_ids or []]
        cleanse_pending = or_(
            ReviewMasterIndex.processing_status == ProcessingStatusType.RAW,
            and_(
                ReviewMasterIndex.processing_status == ProcessingStatusType.FAILED,
                ReviewMasterIndex.error_message.like("Cleanse failed:%"),
            ),
        )

        session = self.db.get_session()
        try:
            if preprocessed_records:
                rows = [
                    {
                        "review_id": UUID(str(record["review_id"])),
                        "platform_review_id": record["platform_review_id"],
                        "refined_text": record["refined_text"],
                        "model_input_text": record.get("model_input_text"),
                        "display_text": record.get("display_text"),
                        "silver_version": record.get("silver_version"),
                        "source_type": record.get("source_type", SOURCE_TYPE_APP_REVIEW),
                    }
                    for record in preprocessed_records
                ]
                review_id_by_platform_review_id: dict[str, UUID] = {}
                for row in rows:
                    platform_review_id = row["platform_review_id"]
                    review_id = row["review_id"]
                    existing_review_id = review_id_by_platform_review_id.get(platform_review_id)
                    if existing_review_id is not None and existing_review_id != review_id:
                        raise ValueError(
                            "Conflicting review_id values for platform_review_id="
                            f"{platform_review_id}: {existing_review_id} != {review_id}"
                        )
                    review_id_by_platform_review_id[platform_review_id] = review_id

                existing_preprocessed_rows = (
                    session.query(
                        ReviewPreprocessed.platform_review_id,
                        ReviewPreprocessed.review_id,
                    )
                    .filter(
                        ReviewPreprocessed.platform_review_id.in_(
                            list(review_id_by_platform_review_id)
                        )
                    )
                    .all()
                )
                mismatched_rows = [
                    (
                        platform_review_id,
                        stored_review_id,
                        review_id_by_platform_review_id[platform_review_id],
                    )
                    for platform_review_id, stored_review_id in existing_preprocessed_rows
                    if stored_review_id != review_id_by_platform_review_id[platform_review_id]
                ]
                if mismatched_rows:
                    platform_review_id, stored_review_id, incoming_review_id = mismatched_rows[0]
                    raise ValueError(
                        "Existing reviews_preprocessed row has a different review_id for "
                        f"platform_review_id={platform_review_id}: "
                        f"{stored_review_id} != {incoming_review_id}"
                    )

                stmt = insert(ReviewPreprocessed).values(rows)
                session.execute(
                    stmt.on_conflict_do_update(
                        index_elements=[ReviewPreprocessed.platform_review_id],
                        set_={
                            "refined_text": stmt.excluded.refined_text,
                            "model_input_text": stmt.excluded.model_input_text,
                            "display_text": stmt.excluded.display_text,
                            "silver_version": stmt.excluded.silver_version,
                            "source_type": stmt.excluded.source_type,
                            "updated_at": func.now(),
                        },
                    )
                )

            if parsed_review_ids:
                session.query(ReviewMasterIndex).filter(
                    ReviewMasterIndex.review_id.in_(parsed_review_ids),
                    cleanse_pending,
                ).update(
                    {
                        'processing_status': ProcessingStatusType.CLEANED,
                        'error_message': None,
                    },
                    synchronize_session=False,
                )
            if parsed_skipped_review_ids:
                session.query(ReviewMasterIndex).filter(
                    ReviewMasterIndex.review_id.in_(parsed_skipped_review_ids),
                    cleanse_pending,
                ).update(
                    {
                        'processing_status': ProcessingStatusType.SKIPPED,
                        'error_message': SKIP_EMPTY_MESSAGE,
                    },
                    synchronize_session=False,
                )
            session.commit()
            logger.info(f"  Updated {len(parsed_review_ids)} records to CLEANED")
            if parsed_skipped_review_ids:
                logger.info(
                    f"  Updated {len(parsed_skipped_review_ids)} empty records to SKIPPED "
                    f"({SKIP_EMPTY_MESSAGE})"
                )
        except Exception:
            session.rollback()
            logger.exception("DB status update failed")
            raise
        finally:
            session.close()
