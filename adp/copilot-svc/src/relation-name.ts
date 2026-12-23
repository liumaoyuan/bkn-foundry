import type { OntologyIr } from "./types/ir.js";

const trimEndpointLabels = (name: string, labels: string[]): string => {
  let value = name.trim();
  const ordered = [
    ...new Set(
      labels.map((label) => label.trim()).filter((label) => label.length >= 2),
    ),
  ].sort((left, right) => right.length - left.length);
  for (const label of ordered) {
    if (value.startsWith(label)) value = value.slice(label.length).trim();
    if (value.endsWith(label))
      value = value.slice(0, Math.max(0, value.length - label.length)).trim();
  }
  return value;
};

const GENERIC_RELATION_NAMES = new Set([
  "关联",
  "关联关系",
  "联系",
  "相关",
  "关系",
  "refers",
  "refer",
  "reference",
  "references",
  "relates",
  "related",
  "relationship",
  "has",
  "belongsto",
]);

type EndpointFallback = {
  source: string[];
  target: string[];
  name: string;
};

/**
 * 模型偶尔只给出「关联」这类泛化关系名。这里按两端对象兜底成领域动词，
 * 让实例图上的关系名称更直观。
 */
const ENDPOINT_FALLBACKS: EndpointFallback[] = [
  {
    source: ["order", "订单"],
    target: ["order_line", "orderline", "订单行"],
    name: "包含",
  },
  {
    source: ["order_line", "orderline", "订单行"],
    target: ["order", "订单"],
    name: "属于",
  },
  {
    source: ["shipment", "物流运单", "运单"],
    target: ["order", "订单"],
    name: "承运",
  },
  {
    source: ["fulfillment_exception", "履约异常", "异常"],
    target: ["order", "订单"],
    name: "归属",
  },
  { source: ["order", "订单"], target: ["customer", "客户"], name: "下单" },
  {
    source: ["inventory", "库存"],
    target: ["warehouse", "仓库"],
    name: "存放于",
  },
  {
    source: ["inventory", "库存"],
    target: ["product", "商品"],
    name: "存货于",
  },
  {
    source: ["order_line", "订单行"],
    target: ["product", "商品"],
    name: "参照",
  },
];

const hasEndpoint = (
  object: { id: string; name: string } | undefined,
  keys: string[],
) => {
  if (!object) return false;
  const id = object.id.trim().toLowerCase();
  const name = object.name.trim();
  return keys.some((key) => key.toLowerCase() === id || key === name);
};

const fallbackNameForEndpoints = (
  source: { id: string; name: string } | undefined,
  target: { id: string; name: string } | undefined,
): string => {
  if (!source || !target) return "";
  const matched = ENDPOINT_FALLBACKS.find(
    (rule) =>
      hasEndpoint(source, rule.source) && hasEndpoint(target, rule.target),
  );
  return matched?.name ?? "";
};

/**
 * 智能构建的关系名只保留关系语义，不重复端点对象名。
 * 例如「存放商品」→「存放」、「库存存放于仓库」→「存放于」。
 */
export function simplifyGeneratedRelationNames(ir: OntologyIr): OntologyIr {
  const objectById = new Map(
    ir.objectTypes.map((object) => [object.id, object]),
  );
  return {
    ...ir,
    relations: ir.relations.map((relation) => {
      const sourceObject = objectById.get(relation.source);
      const targetObject = objectById.get(relation.target);
      const sourceName = sourceObject?.name ?? "";
      const targetName = targetObject?.name ?? "";
      const simplified = trimEndpointLabels(relation.name, [
        sourceName,
        targetName,
      ]);
      const candidate = simplified.length >= 2 ? simplified : relation.name;
      const fallback = GENERIC_RELATION_NAMES.has(
        candidate.trim().toLowerCase(),
      )
        ? fallbackNameForEndpoints(sourceObject, targetObject)
        : "";
      return {
        ...relation,
        name: fallback || candidate,
      };
    }),
  };
}
