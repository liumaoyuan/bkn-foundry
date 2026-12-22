import type { OntologyIr } from "./types/ir.js";

/**
 * 智能构建只负责对象、关系和风险；行动类由平台的规则/动作模块单独维护。
 * 对生成结果和编译入口统一清空，避免旧会话或模型自行返回的 actionTypes 被导入。
 */
export function stripGeneratedActionTypes(ir: OntologyIr): OntologyIr {
  return {
    ...ir,
    actionTypes: [],
  };
}
