import { useEffect, useMemo, useState } from "react";
import {
  api,
  pluginText,
  type AgentReviewBudget,
  type AgentReviewMode,
  type AgentReviewSettingsView,
  type AutoReviewMode,
  type AutoReviewSettings,
} from "../../shared/api";
import { useI18n } from "../../i18n/store";
import { useAppStore } from "../../shared/store/appStore";
import { Button } from "../../shared/ui/Button";
import { Select, type SelectOption } from "../../shared/ui/Select";
import { TitledCard } from "../../shared/ui/TitledCard";
import { useMessage } from "../../shared/ui/message";
import styles from "./ReviewSettingsCard.module.scss";

function errorText(cause: unknown) {
  return cause instanceof Error ? cause.message : String(cause);
}

function useReviewModelOptions(selected: string): SelectOption[] {
  const { models, plugins } = useAppStore();
  const { locale } = useI18n();
  return useMemo(() => {
    const options: SelectOption[] = [];
    const seen = new Set<string>();
    for (const model of models) {
      seen.add(model.model_hash);
      options.push({
        value: model.model_hash,
        label: model.display_name && model.display_name !== model.model_id
          ? `${model.display_name}（${model.model_id}）`
          : model.display_name || model.model_id,
      });
    }
    for (const plugin of plugins) {
      for (const provider of plugin.providers) {
        if (!provider.configured) continue;
        const providerName = pluginText(provider.displayName, locale) || plugin.name;
        for (const model of provider.models.filter((candidate) => candidate.enabled)) {
          seen.add(model.id);
          options.push({ value: model.id, label: `${providerName} · ${model.displayName}` });
        }
      }
    }
    if (selected && !seen.has(selected)) {
      options.push({ value: selected, label: selected });
    }
    return options;
  }, [locale, models, plugins, selected]);
}

export function AgentReviewSettingsCard() {
  const message = useMessage();
  const [saved, setSaved] = useState<AgentReviewSettingsView | null>(null);
  const [mode, setMode] = useState<AgentReviewMode>("official");
  const [model, setModel] = useState("");
  const [budget, setBudget] = useState<AgentReviewBudget>("standard");
  const [instructions, setInstructions] = useState("");
  const [saving, setSaving] = useState(false);
  const modelOptions = useReviewModelOptions(model);

  useEffect(() => {
    let active = true;
    void api.agentReviewSettings().then((view) => {
      if (!active) return;
      setSaved(view);
      setMode(view.mode);
      setModel(view.model);
      setBudget(view.budget);
      setInstructions(view.instructions || view.default_instructions);
    }).catch((cause: unknown) => {
      if (active) message(errorText(cause));
    });
    return () => {
      active = false;
    };
  }, [message]);

  const defaultInstructions = saved?.default_instructions ?? "";
  const effectiveInstructions = instructions.trim() === defaultInstructions.trim() ? "" : instructions.trim();
  const customInstructions = effectiveInstructions !== "";
  const changed = saved !== null && (mode !== saved.mode || model !== saved.model || budget !== saved.budget || effectiveInstructions !== saved.instructions);

  const save = async () => {
    if (mode === "magpie" && !model) {
      message(t("选择 Magpie 模型作为 Agent Review 时必须先选择模型"));
      return;
    }
    try {
      setSaving(true);
      const view = await api.setAgentReviewSettings({ mode, model, budget, instructions: effectiveInstructions });
      setSaved(view);
      setMode(view.mode);
      setModel(view.model);
      setBudget(view.budget);
      setInstructions(view.instructions || view.default_instructions);
      message(t("Agent Review 设置已保存"));
    } catch (cause) {
      message(errorText(cause));
    } finally {
      setSaving(false);
    }
  };

  return <TitledCard title="Agent Review" action={
    <Button size="small" variant="primary" disabled={!saved || !changed || saving} onClick={() => void save()}>
      {saving ? t("保存中…") : t("保存")}
    </Button>
  }>
    <div className={styles.content}>
      <div className={styles.row}>
        <div className={styles.description}>
          <strong>{t("模型来源")}</strong>
          <small>{t("官方模式保持 Cursor 订阅与计费；Magpie 模式由本地模型完成 review。")}</small>
        </div>
        <div className={styles.control}>
          <Select
            ariaLabel={t("Agent Review 模型来源")}
            value={mode}
            disabled={!saved || saving}
            options={[
              { value: "official", label: t("Cursor 官方模型") },
              { value: "magpie", label: t("Magpie 模型") },
            ]}
            onChange={(value) => setMode(value as AgentReviewMode)}
          />
        </div>
      </div>
      <div className={styles.row}>
        <div className={styles.description}>
          <strong>{t("Magpie 模型")}</strong>
          <small>{t("仅在模型来源为 Magpie 时生效，全局用于 Agent Review。")}</small>
        </div>
        <div className={styles.control}>
          <Select
            ariaLabel={t("Agent Review Magpie 模型")}
            value={model}
            disabled={!saved || saving || mode !== "magpie"}
            options={[{ value: "", label: t("请选择模型") }, ...modelOptions]}
            onChange={setModel}
          />
        </div>
      </div>
      <div className={styles.row}>
        <div className={styles.description}>
          <strong>{t("上下文预算")}</strong>
          <small>{t("Magpie 模式下 review 输入的 token 上限，实际会按模型窗口自动收敛。")}</small>
        </div>
        <div className={styles.control}>
          <Select
            ariaLabel={t("Agent Review 上下文预算")}
            value={budget}
            disabled={!saved || saving}
            options={[
              { value: "economy", label: t("省（约 50K token）") },
              { value: "standard", label: t("标准（约 100K token）") },
              { value: "deep", label: t("深入（约 200K token）") },
            ]}
            onChange={(value) => setBudget(value as AgentReviewBudget)}
          />
        </div>
      </div>
      <div className={styles.promptSection}>
        <div className={styles.promptHeader}>
          <div className={styles.description}>
            <strong>{t("提示词")}</strong>
            <small>{customInstructions ? t("已自定义提示词（保存后生效）") : t("当前使用默认提示词")}</small>
          </div>
          <Button
            size="small"
            disabled={!saved || saving || instructions === defaultInstructions}
            onClick={() => setInstructions(defaultInstructions)}
          >
            {t("恢复默认提示词")}
          </Button>
        </div>
        <textarea
          className={styles.promptEditor}
          value={instructions}
          disabled={!saved || saving}
          spellCheck={false}
          aria-label={t("Agent Review 提示词")}
          onChange={(event) => setInstructions(event.target.value)}
        />
        <small className={styles.hint}>{t("官方模式忽略模型、预算与提示词设置。")}</small>
      </div>
    </div>
  </TitledCard>;
}

export function AutoReviewSettingsCard() {
  const message = useMessage();
  const [saved, setSaved] = useState<AutoReviewSettings | null>(null);
  const [mode, setMode] = useState<AutoReviewMode>("official");
  const [model, setModel] = useState("");
  const [saving, setSaving] = useState(false);
  const modelOptions = useReviewModelOptions(model);

  useEffect(() => {
    let active = true;
    void api.autoReviewSettings().then((settings) => {
      if (!active) return;
      setSaved(settings);
      setMode(settings.mode);
      setModel(settings.model);
    }).catch((cause: unknown) => {
      if (active) message(errorText(cause));
    });
    return () => {
      active = false;
    };
  }, [message]);

  const changed = saved !== null && (mode !== saved.mode || model !== saved.model);

  const save = async () => {
    if (mode === "magpie" && !model) {
      message(t("选择 Magpie 模型作为 Auto-Review 分类器时必须先选择模型"));
      return;
    }
    try {
      setSaving(true);
      const settings = await api.setAutoReviewSettings({ mode, model });
      setSaved(settings);
      setMode(settings.mode);
      setModel(settings.model);
      message(t("Auto-Review 设置已保存"));
    } catch (cause) {
      message(errorText(cause));
    } finally {
      setSaving(false);
    }
  };

  return <TitledCard title="Auto-Review" action={
    <Button size="small" variant="primary" disabled={!saved || !changed || saving} onClick={() => void save()}>
      {saving ? t("保存中…") : t("保存")}
    </Button>
  }>
    <div className={styles.content}>
      <div className={styles.row}>
        <div className={styles.description}>
          <strong>{t("分类器来源")}</strong>
          <small>{t("Run Mode 选择 Auto-Review 时，每个需要授权的动作由这里选择的分类器判定。")}</small>
        </div>
        <div className={styles.control}>
          <Select
            ariaLabel={t("Auto-Review 分类器来源")}
            value={mode}
            disabled={!saved || saving}
            options={[
              { value: "official", label: t("Cursor 官方分类器") },
              { value: "magpie", label: t("Magpie 模型") },
            ]}
            onChange={(value) => setMode(value as AutoReviewMode)}
          />
        </div>
      </div>
      <div className={styles.row}>
        <div className={styles.description}>
          <strong>{t("Magpie 模型")}</strong>
          <small>{t("仅在分类器来源为 Magpie 时生效，全局用于 Auto-Review 分类。")}</small>
        </div>
        <div className={styles.control}>
          <Select
            ariaLabel={t("Auto-Review Magpie 模型")}
            value={model}
            disabled={!saved || saving || mode !== "magpie"}
            options={[{ value: "", label: t("请选择模型") }, ...modelOptions]}
            onChange={setModel}
          />
        </div>
      </div>
      <small className={styles.hint}>{t("Auto-Review 只决定动作是否需要手动审批，允许列表仍会生效；官方模式调用失败时会转为手动审批，不会自动放行。")}</small>
    </div>
  </TitledCard>;
}
