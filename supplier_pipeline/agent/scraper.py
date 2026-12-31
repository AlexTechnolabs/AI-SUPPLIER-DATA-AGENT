"""PydanticAI decision-maker agent definition and per-supplier runner."""

from typing import Any

import httpx
from pydantic_ai import Agent, RunContext, UsageLimitExceeded, UsageLimits
from pydantic_ai.exceptions import ModelAPIError, UnexpectedModelBehavior
from pydantic_ai.messages import (
    ModelMessage,
    ModelRequest,
    ModelResponse,
    RetryPromptPart,
    TextPart,
    ThinkingPart,
    ToolCallPart,
    ToolReturnPart,
)
from pydantic_ai.models import Model
from pydantic_ai.settings import ModelSettings
from pydantic_ai.usage import RunUsage

from supplier_pipeline.agent.filters import filter_decision_makers
from supplier_pipeline.agent.prompts import DECISION_MAKER_INSTRUCTIONS, build_supplier_prompt
from supplier_pipeline.agent.tools import (
    ScrapeDeps,
    google_places_serper,
    google_search_serper,
    scrape_website_jina,
)
from supplier_pipeline.core.config import Settings
from supplier_pipeline.core.models import (
    AgentUsageStats,
    DecisionMakerContact,
    SupplierInput,
    SupplierResearchResult,
    SupplierRunTrace,
)
from supplier_pipeline.llm.model import resolve_llm_model

decision_maker_agent = Agent(
    deps_type=ScrapeDeps,
    output_type=SupplierResearchResult,
    instructions=DECISION_MAKER_INSTRUCTIONS,
)

# Zero-tool fallback used only if the tool-calling loop hits UsageLimits after gathering evidence.
_evidence_extractor_agent = Agent(
    output_type=SupplierResearchResult,
    instructions=(
        "Extract all verified senior decision-makers strictly from the provided search/scrape "
        "evidence. Never guess emails or URLs; return an empty contacts list if none are found."
    ),
)


@decision_maker_agent.tool
async def google_search(ctx: RunContext[ScrapeDeps], query: str) -> str:
    """Searches Google to find company websites and LinkedIn profile URLs/titles.

    Input should be a search query string.
    """
    return await google_search_serper(ctx.deps, query)


@decision_maker_agent.tool
async def scrape_website(ctx: RunContext[ScrapeDeps], url: str) -> str:
    """Fetches clean Markdown text from any public webpage URL.

    Pass the full URL starting with https:// or http://.
    """
    return await scrape_website_jina(ctx.deps, url)


def _usage_to_stats(usage: Any) -> AgentUsageStats:
    input_tokens = int(getattr(usage, "input_tokens", 0) or 0)
    output_tokens = int(getattr(usage, "output_tokens", 0) or 0)
    total_tokens = int(
        getattr(usage, "total_tokens", input_tokens + output_tokens)
        or (input_tokens + output_tokens)
    )
    return AgentUsageStats(
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        total_tokens=total_tokens,
        requests=int(getattr(usage, "requests", 0) or 0),
        tool_calls=int(getattr(usage, "tool_calls", 0) or 0),
    )


def _extract_agent_steps(messages: list[ModelMessage]) -> list[dict[str, Any]]:
    """Convert PydanticAI message history into turn-by-turn reasoning, tool calls, and results."""
    tool_returns: dict[str, Any] = {}
    for msg in messages:
        if not isinstance(msg, ModelRequest):
            continue
        for part in msg.parts:
            if isinstance(part, ToolReturnPart):
                tool_returns[part.tool_call_id] = part.content
            elif isinstance(part, RetryPromptPart) and part.tool_call_id:
                tool_returns[part.tool_call_id] = {"retry_error": part.content}

    steps: list[dict[str, Any]] = []
    turn = 0
    for msg in messages:
        if not isinstance(msg, ModelResponse):
            continue
        turn += 1
        reasoning: list[str] = []
        text: list[str] = []
        tool_calls: list[dict[str, Any]] = []
        for part in msg.parts:
            if isinstance(part, ThinkingPart) and part.content:
                reasoning.append(part.content)
            elif isinstance(part, TextPart) and part.content:
                text.append(part.content)
            elif isinstance(part, ToolCallPart):
                try:
                    args: Any = part.args_as_dict()
                except (ValueError, TypeError):
                    args = part.args
                tool_calls.append(
                    {
                        "tool": part.tool_name,
                        "args": args,
                        "result": tool_returns.get(part.tool_call_id),
                    }
                )
        steps.append(
            {
                "turn": turn,
                "reasoning": reasoning,
                "text": text,
                "tool_calls": tool_calls,
            }
        )
    return steps


async def scrape_supplier_decision_makers(
    supplier: SupplierInput,
    settings: Settings,
    *,
    model: Model | str | None = None,
    http_client: httpx.AsyncClient | None = None,
    agent_trace_out: list[dict[str, Any]] | None = None,
) -> tuple[list[DecisionMakerContact], SupplierRunTrace]:
    """Run Workflow 1 for one supplier and return filtered contacts plus run trace."""
    resolved_model = resolve_llm_model(settings) if model is None else model
    model_settings = ModelSettings(max_tokens=settings.llm_max_tokens)
    own_client = http_client is None
    client = httpx.AsyncClient(timeout=25.0) if own_client else http_client
    deps = ScrapeDeps(settings=settings, http_client=client)
    run_usage = RunUsage()
    instructions = DECISION_MAKER_INSTRUCTIONS
    places_summary = ""
    user_prompt = build_supplier_prompt(
        supplier,
        max_searches=settings.scraper_max_searches,
        max_scrapes=settings.scraper_max_scrapes,
    )

    primary_messages: list[ModelMessage] = []
    fallback_messages: list[ModelMessage] = []
    fallback_used = False
    raw_contacts: list[DecisionMakerContact] = []
    kept: list[DecisionMakerContact] = []
    filtered_hr = 0
    filtered_generic_email = 0
    error_text: str | None = None

    try:
        has_site_and_phone = bool(supplier.supplier_website and supplier.supplier_telephone)
        if (
            settings.serper_api_key
            and settings.scraper_max_searches >= 2
            and not has_site_and_phone
        ):
            places_query = f"{supplier.name} {supplier.address}".strip()
            places_summary = await google_places_serper(
                deps, places_query, supplier_name=supplier.name
            )
            user_prompt = build_supplier_prompt(
                supplier,
                places_summary=places_summary,
                max_searches=max(0, settings.scraper_max_searches - deps.serper_credits_used),
                max_scrapes=settings.scraper_max_scrapes,
            )
        try:
            async with decision_maker_agent.iter(
                user_prompt,
                deps=deps,
                model=resolved_model,
                model_settings=model_settings,
                usage=run_usage,
                usage_limits=UsageLimits(
                    request_limit=settings.scraper_request_limit,
                    tool_calls_limit=settings.scraper_tool_calls_limit,
                ),
            ) as agent_run:
                try:
                    async for _ in agent_run:
                        pass
                finally:
                    primary_messages = list(agent_run.all_messages())
            assert agent_run.result is not None
            raw_contacts = agent_run.result.output.contacts
        except (UsageLimitExceeded, ModelAPIError, UnexpectedModelBehavior) as exc:
            if (
                not deps.evidence
                or (not deps.queries_run and not deps.urls_scraped)
                or getattr(exc, "status_code", None) in {401, 402, 403}
            ):
                error_text = str(exc)
            else:
                fallback_used = True
                evidence_prompt = (
                    f"{user_prompt}\n\nCollected Evidence:\n"
                    + "\n\n".join(deps.evidence)[: settings.scraper_evidence_max_chars]
                )
                fallback_usage = RunUsage()
                try:
                    fallback = await _evidence_extractor_agent.run(
                        evidence_prompt,
                        model=resolved_model,
                        model_settings=model_settings,
                        usage=fallback_usage,
                        usage_limits=UsageLimits(
                            request_limit=settings.scraper_fallback_request_limit
                        ),
                    )
                    fallback_messages = list(fallback.all_messages())
                    raw_contacts = fallback.output.contacts
                    run_usage.incr(fallback_usage)
                    # Keep error_text if primary hit a provider error and fallback found nobody.
                    if not raw_contacts and isinstance(exc, ModelAPIError):
                        error_text = str(exc)
                except Exception as fb_exc:
                    error_text = f"{exc}; fallback failed: {fb_exc}"
        except Exception as exc:
            error_text = str(exc)
            if agent_trace_out is not None:
                agent_trace_out.append(
                    {
                        "sup_id": supplier.sup_id,
                        "supplier_name": supplier.name,
                        "supplier_address": supplier.address,
                        "instructions": instructions,
                        "user_prompt": user_prompt,
                        "places_precheck": places_summary,
                        "serper_credits_used": deps.serper_credits_used,
                        "steps": _extract_agent_steps(primary_messages),
                        "fallback_used": fallback_used,
                        "fallback_steps": _extract_agent_steps(fallback_messages),
                        "raw_answer": [],
                        "filtered_answer": [],
                        "contacts_filtered_hr": 0,
                        "contacts_filtered_generic_email": 0,
                        "usage": _usage_to_stats(run_usage).model_dump(),
                        "error": error_text,
                    }
                )
            raise
    finally:
        if own_client:
            await client.aclose()

    # Never allow isProcessed=2 when the agent returned [] without running a search or scrape.
    if error_text is None and not raw_contacts and not deps.queries_run and not deps.urls_scraped:
        error_text = "Agent returned 0 contacts without running any search or scrape"

    if error_text is None:
        kept, filtered_hr, filtered_generic_email = filter_decision_makers(raw_contacts)

    if agent_trace_out is not None:
        agent_trace_out.append(
            {
                "sup_id": supplier.sup_id,
                "supplier_name": supplier.name,
                "supplier_address": supplier.address,
                "instructions": instructions,
                "user_prompt": user_prompt,
                "places_precheck": places_summary,
                "serper_credits_used": deps.serper_credits_used,
                "steps": _extract_agent_steps(primary_messages),
                "fallback_used": fallback_used,
                "fallback_steps": _extract_agent_steps(fallback_messages),
                "raw_answer": [c.model_dump() for c in raw_contacts],
                "filtered_answer": [c.model_dump() for c in kept],
                "contacts_filtered_hr": filtered_hr,
                "contacts_filtered_generic_email": filtered_generic_email,
                "usage": _usage_to_stats(run_usage).model_dump(),
                "error": error_text,
            }
        )

    trace = SupplierRunTrace(
        sup_id=supplier.sup_id,
        supplier_name=supplier.name,
        queries_run=deps.queries_run,
        urls_scraped=deps.urls_scraped,
        serper_credits_used=deps.serper_credits_used,
        contacts_kept=len(kept),
        contacts_filtered_hr=filtered_hr,
        contacts_filtered_generic_email=filtered_generic_email,
        usage=_usage_to_stats(run_usage),
        error=error_text,
    )
    return kept, trace

