import { useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, useParams } from "@tanstack/react-router";
import { Bot, Plus } from "lucide-react";
import { useEffect, useRef, useState, type SyntheticEvent } from "react";
import { ApiError, cancelRun, listAgents, streamRun } from "@/api/client";
import type { ErrorBody } from "@/api/types";
import { ErrorNotice } from "@/components/common";
import { CrumbSep, TopBar } from "@/components/page";
import { Composer } from "@/components/playground/composer";
import { useRunTrace } from "@/components/playground/hooks";
import { AssistantMessage, UserMessage } from "@/components/playground/message";
import { RunPanel, type PanelTab } from "@/components/playground/run-panel";
import { Button } from "@/components/ui/button";
import { applyEvent, emptyAssistantTurn, type AssistantTurn, type ChatTurn } from "@/lib/chat";
import { setLastAgent } from "@/lib/last-agent";
import { finishTimeline, recordEvent, startTimeline, type Timeline } from "@/lib/playground-timeline";

function newThreadId(): string {
  return `studio-${crypto.randomUUID()}`;
}

function errorBody(err: unknown): ErrorBody {
  if (err instanceof ApiError) return { code: err.code === "network" ? "unknown" : err.code, message: err.message };
  return { code: "unknown", message: err instanceof Error ? err.message : String(err) };
}

/** Chat with one agent, streaming its run events. */
export function PlaygroundPage() {
  const { agentId } = useParams({ from: "/agents/$agentId" });
  useEffect(() => {
    setLastAgent(agentId);
  }, [agentId]);
  // A new agent starts a new conversation.
  return <Chat key={agentId} agentId={agentId} />;
}

function Chat({ agentId }: { agentId: string }) {
  const queryClient = useQueryClient();
  const agents = useQuery({ queryKey: ["agents"], queryFn: ({ signal }) => listAgents(signal) });
  const agent = agents.data?.items.find((a) => a.id === agentId);
  const [threadId, setThreadId] = useState(newThreadId);
  const [turns, setTurns] = useState<ChatTurn[]>([]);
  // Browser-side timing of each assistant turn, in the same order as the assistant turns.
  const [timelines, setTimelines] = useState<Timeline[]>([]);
  const [input, setInput] = useState("");
  const [abort, setAbort] = useState<AbortController | null>(null);
  const [panelTab, setPanelTab] = useState<PanelTab>("run");
  const bottom = useRef<HTMLDivElement>(null);
  // Id of the run being streamed. Runs outlive the connection, so leaving the page or
  // starting a new chat must cancel it on the server, not just close the stream.
  const activeRun = useRef<string | undefined>(undefined);
  const busy = abort !== null;

  useEffect(() => {
    bottom.current?.scrollIntoView({ block: "end" });
  }, [turns]);
  useEffect(
    () => () => {
      if (activeRun.current) void cancelRun(activeRun.current).catch(() => undefined);
      abort?.abort();
    },
    [abort],
  );

  const updateLast = (fn: (turn: AssistantTurn) => AssistantTurn) => {
    setTurns((prev) => {
      const last = prev.at(-1);
      return last?.role === "assistant" ? [...prev.slice(0, -1), fn(last)] : prev;
    });
  };
  const updateTimeline = (fn: (timeline: Timeline) => Timeline) => {
    setTimelines((prev) => {
      const last = prev.at(-1);
      return last ? [...prev.slice(0, -1), fn(last)] : prev;
    });
  };

  const send = async (text: string) => {
    const controller = new AbortController();
    setAbort(controller);
    setTurns((prev) => [...prev, { role: "user", text }, emptyAssistantTurn()]);
    setTimelines((prev) => [...prev, startTimeline(Date.now())]);
    try {
      await streamRun(
        agentId,
        { messages: [{ role: "user", content: [{ type: "text", text }] }], thread_id: threadId, resource_id: "studio" },
        {
          onRunId: (runId) => {
            // Chunks already queued may still arrive after Stop: ignore them.
            if (controller.signal.aborted) return;
            activeRun.current = runId;
            updateLast((turn) => ({ ...turn, run_id: runId }));
          },
          onEvent: (event) => {
            if (controller.signal.aborted) return;
            activeRun.current = event.type === "run_finished" ? undefined : (activeRun.current ?? event.run_id);
            updateLast((turn) => applyEvent(turn, event));
            const now = Date.now();
            updateTimeline((timeline) => recordEvent(timeline, event, now));
          },
        },
        controller.signal,
      );
      // A stream that ends without `run_finished` was cut off.
      updateLast((turn) =>
        turn.status === "streaming" || turn.status === "running"
          ? { ...turn, status: "failed", error: { code: "unknown", message: "The stream ended early." } }
          : turn,
      );
    } catch (err) {
      const aborted = err instanceof DOMException && err.name === "AbortError";
      updateLast((turn) =>
        aborted ? { ...turn, status: "cancelled" } : { ...turn, status: "failed", error: errorBody(err) },
      );
    } finally {
      activeRun.current = undefined;
      setAbort(null);
      const now = Date.now();
      updateTimeline((timeline) => finishTimeline(timeline, now));
      void queryClient.invalidateQueries({ queryKey: ["traces"] });
    }
  };

  const submit = (e?: SyntheticEvent) => {
    e?.preventDefault();
    const text = input.trim();
    if (text === "" || busy) return;
    setInput("");
    void send(text);
  };

  // The run outlives the connection, so Stop cancels it on the server; it waits until the
  // run id arrives (response header, before any event).
  const lastTurn = turns.at(-1);
  const runningId = lastTurn?.role === "assistant" ? lastTurn.run_id : undefined;
  const stop = () => {
    // The ref, not the turn: it is cleared once the run ends, so a finished run is never
    // cancelled and a stopped one is not cancelled twice.
    if (activeRun.current) void cancelRun(activeRun.current).catch(() => undefined);
    activeRun.current = undefined;
    abort?.abort();
  };

  const reset = () => {
    stop();
    setTurns([]);
    setTimelines([]);
    setThreadId(newThreadId());
  };

  const latest = lastTurn?.role === "assistant" ? lastTurn : undefined;
  const latestTrace = useRunTrace(agentId, latest?.run_id, latest !== undefined && !busy);
  let assistantIndex = 0;

  return (
    <div className="flex h-full min-h-0 flex-col">
      <TopBar
        crumbs={
          <>
            <Link to="/agents" className="hover:text-foreground">
              Agents
            </Link>
            <CrumbSep />
            <span>{agentId}</span>
          </>
        }
      >
        <Button variant="ghost" asChild>
          <Link to="/traces" search={{ agent: agentId }}>
            Traces
          </Link>
        </Button>
        <Button onClick={reset} disabled={turns.length === 0}>
          <Plus aria-hidden />
          New chat
        </Button>
      </TopBar>

      <div className="flex min-h-0 grow">
        <section aria-label="Conversation" className="flex min-w-0 grow flex-col px-7 pt-6 pb-5">
          <div className="mx-auto flex min-h-0 w-full max-w-[720px] grow flex-col gap-[18px]">
            <div className="-mx-2 flex min-h-0 grow flex-col gap-[18px] overflow-y-auto px-2" aria-live="polite">
              {agents.isError && <ErrorNotice error={agents.error} />}
              {agents.isSuccess && !agent && (
                <ErrorNotice error={new Error(`The server has no agent named "${agentId}".`)} />
              )}
              {turns.length === 0 && (
                <div className="m-auto flex max-w-md flex-col items-center gap-2 text-center">
                  <span className="grid size-10 place-items-center rounded-[10px] border border-[#26262b] bg-accent">
                    <Bot className="size-5 text-ember" aria-hidden />
                  </span>
                  <p className="text-[15px] font-medium">Chat with {agentId}</p>
                  {agent?.description && <p className="text-muted-foreground">{agent.description}</p>}
                  <p className="text-subtle">Text, reasoning and tool calls stream in as the agent works.</p>
                </div>
              )}
              {turns.map((turn, i) => {
                if (turn.role === "user") return <UserMessage key={i} text={turn.text} />;
                const timeline = timelines[assistantIndex++];
                return (
                  <AssistantTurnView
                    key={i}
                    agentId={agentId}
                    turn={turn}
                    timeline={timeline}
                    finished={!(busy && i === turns.length - 1)}
                  />
                );
              })}
              <div ref={bottom} />
            </div>

            <Composer
              agentId={agentId}
              value={input}
              onChange={setInput}
              onSubmit={submit}
              busy={busy}
              canStop={runningId !== undefined}
              onStop={stop}
              toolCount={agent?.tools.length}
              onShowTools={() => {
                setPanelTab("config");
              }}
            />
          </div>
        </section>

        <RunPanel
          tab={panelTab}
          onTabChange={setPanelTab}
          agentId={agentId}
          agent={agent}
          threadId={threadId}
          turn={latest}
          timeline={latest ? timelines.at(-1) : undefined}
          trace={latestTrace}
        />
      </div>
    </div>
  );
}

/** An assistant turn with the link to its trace once the run is over. */
function AssistantTurnView({
  agentId,
  turn,
  timeline,
  finished,
}: {
  agentId: string;
  turn: AssistantTurn;
  timeline: Timeline | undefined;
  finished: boolean;
}) {
  const trace = useRunTrace(agentId, turn.run_id, finished);
  return (
    <AssistantMessage turn={turn} timeline={timeline} traceId={trace.type === "found" ? trace.traceId : undefined} />
  );
}
