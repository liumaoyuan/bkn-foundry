from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
import re
from unicodedata import normalize as unicode_normalize

from sqlalchemy import select
from sqlalchemy.orm import Session

from .models import LexiconVersion, Predicate, RelationLexicon, TermLexicon
from ..query_safety import ordered_models


DEFAULT_LEXICON_VERSION = "report-graph-lexicon-v1"
DERIVED_STATE_PHRASES: tuple[str, ...] = tuple(
    sorted(
        {
            "准备出港",
            "出港准备",
            "待出港",
            "即将出港",
            "预计出港",
            "可出航",
            "具备出港条件",
        },
        key=len,
        reverse=True,
    )
)


def derived_state_spans(text: str) -> list[tuple[int, int]]:
    spans: list[tuple[int, int]] = []
    occupied: set[int] = set()
    for phrase in DERIVED_STATE_PHRASES:
        for match in re.finditer(re.escape(phrase), text):
            positions = set(range(match.start(), match.end()))
            if positions & occupied:
                continue
            spans.append((match.start(), match.end()))
            occupied.update(positions)
    return sorted(spans)


def is_derived_state_predicate(value: str) -> bool:
    normalized = re.sub(r"\s+", "", unicode_normalize("NFKC", value)).casefold()
    return any(
        phrase.casefold() in normalized
        for phrase in DERIVED_STATE_PHRASES
    )


@dataclass(frozen=True)
class LexiconTerm:
    surface_form: str
    canonical_meaning: str
    entity_type: str
    aliases: tuple[str, ...] = ()
    abbreviations: tuple[str, ...] = ()
    scope: str = "default"


DEFAULT_TERMS: tuple[LexiconTerm, ...] = (
    LexiconTerm("中国", "中国", "Country", aliases=("中华人民共和国", "中方")),
    LexiconTerm("美国", "美国", "Country", aliases=("美方", "美军")),
    LexiconTerm("日本", "日本", "Country", aliases=("日方", "日本自卫队")),
    LexiconTerm("菲律宾", "菲律宾", "Country"),
    LexiconTerm("越南", "越南", "Country"),
    LexiconTerm("韩国", "韩国", "Country"),
    LexiconTerm("朝鲜", "朝鲜", "Country"),
    LexiconTerm("俄罗斯", "俄罗斯", "Country"),
    LexiconTerm("澳大利亚", "澳大利亚", "Country"),
    LexiconTerm("台湾", "台湾", "Country"),
    LexiconTerm("东海舰队", "东海舰队", "Organization"),
    LexiconTerm(
        "第3驱逐舰支队", "第3驱逐舰支队", "Organization", aliases=("第三驱逐舰支队",)
    ),
    LexiconTerm("宁波基地", "宁波基地", "Facility"),
    LexiconTerm("宁波", "宁波", "Location", aliases=("甬城",)),
    LexiconTerm("辽宁舰", "辽宁舰", "Equipment", aliases=("16号舰",)),
    LexiconTerm("山东舰", "山东舰", "Equipment", aliases=("17号舰",)),
    LexiconTerm("张三", "张三", "Person"),
    LexiconTerm("李四", "李四", "Person"),
    LexiconTerm("王五", "王五", "Person"),
    LexiconTerm("联合演训", "联合演训", "Event", aliases=("联合演习",)),
)


PREDICATE_ALIASES: dict[str, tuple[str, ...]] = {
    "隶属": ("隶属于", "隶属", "属于", "归建"),
    "指挥": ("指挥",),
    "下辖": ("下辖", "管辖"),
    "驻泊": ("驻泊于", "驻泊", "停泊于", "停泊", "驻扎于", "驻扎"),
    "位于": ("位于", "地处", "出现于", "出现在"),
    "配备": ("配备", "装备", "列装"),
    "参与": ("参与", "参加"),
    "发生于": ("发生于", "发生在", "举行于"),
    "调动": ("调往", "调动到", "调动", "转隶"),
    "伴随": ("伴随", "随同"),
    "支援": ("支援", "保障"),
    "对应": ("对应",),
    "别名": ("又称", "别名", "代号"),
    "隶属国家": ("隶属国家", "所属国家", "归属国家", "国籍为"),
    "出发": (
        "驶离",
        "离开",
        "出港",
        "出发",
        "departed",
        "left port",
        "sailed",
    ),
    "驶往": (
        "驶往",
        "驶向",
        "前往",
        "开往",
        "抵近",
        "返回",
        "headed",
        "moved toward",
        "arrived",
        "returned",
    ),
    "经过": ("经过", "途经", "通过", "穿越", "经", "passed"),
    "进入": ("进入", "驶入", "进港", "入港", "entered", "entering"),
    "巡逻": ("巡逻", "巡航", "战备巡航", "patrolled"),
    "侦察": ("侦察", "抵近侦察", "监视", "观察"),
    "跟踪": ("跟踪", "尾随", "持续跟踪"),
    "接近": ("接近", "逼近", "靠拢"),
    "拦截": ("拦截", "驱离", "警告驱离"),
    "部署": ("部署", "前出", "调动", "转场"),
    "发射": ("发射", "试射", "齐射"),
    "起降": ("起降", "降落", "起飞", "回收"),
    "会合": ("会合", "汇合", "集结"),
    "派出": ("派出", "派遣", "调派"),
    "组成编队": ("组成", "编成"),
    "发送识别信号": ("发送", "播发", "传输"),
    "接收识别信号": ("接收", "收到"),
}

INVERSE_PREDICATES = {
    "下辖": "隶属",
    "隶属": "下辖",
    "指挥": "受指挥",
    "受指挥": "指挥",
}

PASSIVE_PREFIXES = ("由", "受到", "被")
DIRECTION_INVERSE_PREDICATES = {
    "接收识别信号": "发送识别信号",
}

TYPE_CONSTRAINTS: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    "隶属": (
        ("Organization", "Facility", "Equipment"),
        ("Organization", "Facility", "Equipment"),
    ),
    "指挥": (("Person", "Organization"), ("Organization", "Equipment")),
    "下辖": (("Organization",), ("Organization", "Facility", "Equipment")),
    "驻泊": (("Equipment", "Organization"), ("Facility", "Location")),
    "位于": (
        ("Organization", "Facility", "Equipment", "Event"),
        ("Location", "Facility"),
    ),
    "配备": (("Organization", "Facility"), ("Equipment",)),
    "参与": (("Person", "Organization", "Equipment"), ("Event",)),
    "发生于": (("Event",), ("Location", "Facility")),
    "调动": (
        ("Person", "Organization", "Equipment"),
        ("Organization", "Facility", "Location"),
    ),
    "伴随": (
        ("Person", "Organization", "Equipment"),
        ("Person", "Organization", "Equipment"),
    ),
    "支援": (
        ("Person", "Organization", "Equipment"),
        ("Person", "Organization", "Equipment"),
    ),
    "隶属国家": (("Organization", "Equipment", "Facility"), ("Country",)),
    "出发": (("Equipment", "Organization"), ("Location", "Facility")),
    "驶往": (("Equipment", "Organization"), ("Location", "Facility")),
    "经过": (("Equipment", "Organization"), ("Location", "Facility")),
    "进入": (("Equipment", "Organization"), ("Location", "Facility")),
    "巡逻": (("Equipment", "Organization"), ("Location", "Facility")),
    "侦察": (("Equipment", "Organization"), ("Equipment", "Facility", "Location")),
    "跟踪": (("Equipment",), ("Equipment",)),
    "接近": (("Equipment",), ("Equipment", "Facility")),
    "拦截": (("Equipment",), ("Equipment",)),
    "部署": (("Equipment", "Organization"), ("Facility", "Location")),
    "发射": (("Equipment", "Organization"), ("Equipment", "Facility")),
    "起降": (("Equipment",), ("Facility",)),
    "会合": (("Equipment", "Organization"), ("Equipment", "Organization")),
    "派出": (
        ("Organization", "Facility"),
        ("Equipment", "Person", "Organization"),
    ),
    "组成编队": (
        ("Equipment", "Organization"),
        ("Equipment", "Organization"),
    ),
    "发送识别信号": (
        ("Equipment", "Organization"),
        ("Equipment", "Organization"),
    ),
    "接收识别信号": (
        ("Equipment", "Organization"),
        ("Equipment", "Organization"),
    ),
}


def normalize_term(value: str) -> str:
    value = unicode_normalize("NFKC", value or "").lower()
    return re.sub(r"[\W_]+", "", value, flags=re.UNICODE)


def _ensure_version(db: Session, model, version: str, description: str) -> None:
    if db.scalar(select(model.id).where(model.version == version).limit(1)):
        return
    checksum = sha256(version.encode("utf-8")).hexdigest()
    db.add(
        model(
            version=version,
            checksum=checksum,
            description=description,
            metadata_json={"seed": True},
        )
    )


def _ensure_predicates(db: Session, space_id: str) -> None:
    existing = {
        item.canonical_name
        for item in db.scalars(
            select(Predicate).where(Predicate.space_id == space_id)
        ).all()
    }
    created: dict[str, Predicate] = {}
    for canonical in PREDICATE_ALIASES:
        if canonical in existing:
            continue
        source_types, target_types = TYPE_CONSTRAINTS.get(
            canonical,
            ((), ()),
        )
        predicate = Predicate(
            space_id=space_id,
            canonical_name=canonical,
            source_type_constraint=list(source_types),
            target_type_constraint=list(target_types),
            examples=list(PREDICATE_ALIASES[canonical]),
            review_status="approved",
        )
        db.add(predicate)
        created[canonical] = predicate
    if created:
        db.flush()
    all_predicates = {
        item.canonical_name: item
        for item in db.scalars(
            select(Predicate).where(Predicate.space_id == space_id)
        ).all()
    }
    for canonical, inverse in INVERSE_PREDICATES.items():
        predicate = all_predicates.get(canonical)
        inverse_predicate = all_predicates.get(inverse)
        if predicate is not None and inverse_predicate is not None:
            predicate.inverse_predicate_id = inverse_predicate.id


def _ensure_relation_lexicon(db: Session, space_id: str) -> None:
    existing = {
        normalize_term(item.surface_form): item
        for item in db.scalars(
            select(RelationLexicon).where(
                RelationLexicon.space_id == space_id,
                RelationLexicon.version == 1,
            )
        ).all()
    }
    predicates = {
        item.canonical_name: item
        for item in db.scalars(
            select(Predicate).where(Predicate.space_id == space_id)
        ).all()
    }
    for canonical, aliases in PREDICATE_ALIASES.items():
        predicate = predicates.get(canonical)
        if predicate is None:
            continue
        source_types, target_types = TYPE_CONSTRAINTS.get(canonical, ((), ()))
        for surface_form in aliases:
            normalized_surface = normalize_term(surface_form)
            relation_term = existing.get(normalized_surface)
            if relation_term is not None:
                if relation_term.canonical_predicate_name != canonical:
                    relation_term.canonical_predicate_name = canonical
                    relation_term.inverse_predicate_id = predicate.inverse_predicate_id
                    relation_term.source_type_constraint = list(source_types)
                    relation_term.target_type_constraint = list(target_types)
                    relation_term.examples = list(aliases)
                    relation_term.review_status = "approved"
                continue
            relation_term = RelationLexicon(
                space_id=space_id,
                surface_form=surface_form,
                canonical_predicate_name=canonical,
                inverse_predicate_id=predicate.inverse_predicate_id,
                source_type_constraint=list(source_types),
                target_type_constraint=list(target_types),
                scope="default",
                examples=list(aliases),
                negative_examples=[],
                review_status="approved",
                version=1,
            )
            db.add(relation_term)
            existing[normalized_surface] = relation_term


def seed_default_lexicon(
    db: Session,
    space_id: str,
    *,
    version: str = DEFAULT_LEXICON_VERSION,
) -> None:
    _ensure_version(db, LexiconVersion, version, "报文图谱默认术语基线")
    _ensure_predicates(db, space_id)
    _ensure_relation_lexicon(db, space_id)
    existing = {
        normalize_term(item.surface_form)
        for item in db.scalars(
            select(TermLexicon).where(
                TermLexicon.space_id == space_id,
                TermLexicon.version == 1,
            )
        ).all()
    }
    for item in DEFAULT_TERMS:
        if normalize_term(item.surface_form) in existing:
            continue
        db.add(
            TermLexicon(
                space_id=space_id,
                surface_form=item.surface_form,
                canonical_meaning=item.canonical_meaning,
                entity_type=item.entity_type,
                aliases=list(item.aliases),
                abbreviations=list(item.abbreviations),
                scope=item.scope,
                confidence=1.0,
                review_status="approved",
                version=1,
            )
        )
    db.flush()


def active_terms(
    db: Session,
    space_id: str,
    *,
    scope: str = "default",
    now: datetime | None = None,
) -> list[TermLexicon]:
    current = now or datetime.now(UTC)
    terms = ordered_models(
        db,
        select(TermLexicon).where(
                TermLexicon.space_id == space_id,
                TermLexicon.scope.in_({scope, "default"}),
                TermLexicon.review_status == "approved",
        ),
        model=TermLexicon,
        order_by=(
            TermLexicon.version.desc(),
            TermLexicon.surface_form.asc(),
        ),
    )
    latest_by_surface: dict[tuple[str, str, str], TermLexicon] = {}
    for term in terms:
        latest_by_surface.setdefault(
            (
                term.scope,
                normalize_term(term.surface_form),
                normalize_term(term.canonical_meaning),
            ),
            term,
        )
    visible: list[TermLexicon] = []
    for term in latest_by_surface.values():
        if term.valid_from and term.valid_from > current:
            continue
        if term.valid_to and term.valid_to < current:
            continue
        visible.append(term)
    return visible


def surface_forms(term: TermLexicon) -> list[str]:
    values = [
        term.surface_form,
        *(term.aliases or []),
        *(term.abbreviations or []),
    ]
    return sorted(
        {item.strip() for item in values if item and item.strip()},
        key=len,
        reverse=True,
    )


def predicate_surfaces() -> list[tuple[str, str]]:
    surfaces: list[tuple[str, str]] = []
    seen: set[str] = set()
    for canonical, aliases in PREDICATE_ALIASES.items():
        for alias in aliases:
            if alias in seen:
                continue
            seen.add(alias)
            surfaces.append((alias, canonical))
    return sorted(surfaces, key=lambda item: len(item[0]), reverse=True)


def resolve_predicate(
    db: Session,
    space_id: str,
    raw: str,
) -> tuple[Predicate | None, str, bool]:
    text = (raw or "").strip()
    inverse = any(text.startswith(prefix) for prefix in PASSIVE_PREFIXES)
    clean = text
    for prefix in PASSIVE_PREFIXES:
        if clean.startswith(prefix):
            clean = clean[len(prefix) :]
            break
    relation_entries = ordered_models(
        db,
        select(RelationLexicon).where(
            RelationLexicon.space_id == space_id,
            RelationLexicon.surface_form == clean,
            RelationLexicon.review_status == "approved",
        ),
        model=RelationLexicon,
        order_by=(RelationLexicon.version.desc(),),
        limit=1,
    )
    relation_entry = relation_entries[0] if relation_entries else None
    canonical = (
        relation_entry.canonical_predicate_name
        if relation_entry is not None
        else next(
            (
                name
                for name, aliases in PREDICATE_ALIASES.items()
                if clean == name or clean in aliases
            ),
            "",
        )
    )
    if not canonical:
        return None, "", inverse
    predicates = {
        item.canonical_name: item
        for item in db.scalars(
            select(Predicate).where(Predicate.space_id == space_id)
        ).all()
    }
    predicate = predicates.get(canonical)
    if inverse:
        if relation_entry is not None and relation_entry.inverse_predicate_id:
            inverse_predicate = db.get(
                Predicate,
                relation_entry.inverse_predicate_id,
            )
            if inverse_predicate is not None:
                predicate = inverse_predicate
                canonical = inverse_predicate.canonical_name
        elif canonical in INVERSE_PREDICATES:
            predicate = predicates.get(INVERSE_PREDICATES[canonical], predicate)
            canonical = INVERSE_PREDICATES[canonical]
    elif canonical in DIRECTION_INVERSE_PREDICATES:
        inverse = True
        canonical = DIRECTION_INVERSE_PREDICATES[canonical]
        predicate = predicates.get(canonical, predicate)
    return predicate, canonical, inverse


def predicate_document(item: Predicate) -> dict:
    return {
        "id": item.id,
        "canonical_name": item.canonical_name,
        "inverse_predicate_id": item.inverse_predicate_id,
        "source_type_constraint": item.source_type_constraint or [],
        "target_type_constraint": item.target_type_constraint or [],
        "scope": item.scope,
        "examples": item.examples or [],
        "negative_examples": item.negative_examples or [],
        "review_status": item.review_status,
        "version": item.version,
    }
