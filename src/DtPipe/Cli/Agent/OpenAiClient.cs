using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using System.ClientModel;
using System.ClientModel.Primitives;
using OpenAI;
using OpenAI.Chat;

namespace DtPipe.Cli.Agent;

// The OpenAI .NET SDK flags ChatCompletionOptions.Seed with OPENAI001 ("for evaluation
// purposes only"). It is what makes an agent run deterministic and replicable, so the
// diagnostic is suppressed for this file.
#pragma warning disable OPENAI001

public class OpenAiClient : ILlmClient, IStreamingLlmClient
{
    private readonly string _apiKey;
    private readonly TimeSpan _chatTimeout;
    private readonly int _maxOutputTokens;

    public string ProviderName => "openai";
    internal bool HasApiKey => !string.IsNullOrEmpty(_apiKey);

    public OpenAiClient(string? apiKey = null, TimeSpan? chatTimeout = null, int? maxOutputTokens = null)
    {
        _apiKey = apiKey ?? Environment.GetEnvironmentVariable("DTPIPE_LLM_API_KEY") ?? "";
        _chatTimeout = chatTimeout ?? AgentOptions.DefaultLlmTimeout;
        _maxOutputTokens = maxOutputTokens ?? TurnLimits.DefaultMaxOutputTokens;
    }

    public Task<List<string>> ListModelsAsync(string baseUrl, CancellationToken ct = default)
        => LlmHttp.Shared.ListModelsAsync(baseUrl.TrimEnd('/') + "/v1/models", list: "data", name: "id", _apiKey, ct);

    /// <summary>
    /// Pipeline options for one endpoint, separated from the client so the deadline is assertable.
    ///
    /// <para>
    /// The SDK pipeline carries its own <c>NetworkTimeout</c>, left without a bound for the reason
    /// <see cref="LlmHttp.Unbounded"/> gives.
    /// </para>
    /// </summary>
    internal static OpenAIClientOptions BuildClientOptions(string baseUrl)
    {
        var options = new OpenAIClientOptions
        {
            NetworkTimeout = System.Threading.Timeout.InfiniteTimeSpan,
            Transport = new HttpClientPipelineTransport(LlmHttp.Shared),
        };
        if (!string.IsNullOrEmpty(baseUrl))
            options.Endpoint = new Uri(baseUrl.TrimEnd('/') + "/v1");
        return options;
    }

    /// <summary>
    /// The key is optional: a server that does not authenticate is a valid target, and model listing
    /// already sends no header without one. The SDK refuses an empty credential, so a placeholder
    /// stands in for the missing key; a server that does authenticate answers 401 and the turn
    /// reports it.
    /// </summary>
    internal ChatClient BuildClient(string baseUrl, string model)
    {
        var key = string.IsNullOrEmpty(_apiKey) ? NoKeyPlaceholder : _apiKey;
        return new ChatClient(model, new ApiKeyCredential(key), BuildClientOptions(baseUrl));
    }

    private const string NoKeyPlaceholder = "no-key";

    private static List<OpenAI.Chat.ChatMessage> MapMessages(List<ChatMessage> messages)
    {
        var sdkMessages = new List<OpenAI.Chat.ChatMessage>();
        foreach (var msg in messages)
        {
            if (msg.Role.Equals("system", StringComparison.OrdinalIgnoreCase))
                sdkMessages.Add(new SystemChatMessage(msg.Content));
            else if (msg.Role.Equals("user", StringComparison.OrdinalIgnoreCase))
                sdkMessages.Add(new UserChatMessage(msg.Content));
            else if (msg.Role.Equals("assistant", StringComparison.OrdinalIgnoreCase))
            {
                if (msg.ToolCalls != null && msg.ToolCalls.Count > 0)
                {
                    var assistantToolCalls = msg.ToolCalls.Select(tc => ChatToolCall.CreateFunctionToolCall(tc.Id, tc.Name, BinaryData.FromString(tc.Arguments.GetRawText()))).ToList();
                    var assistantMsg = new AssistantChatMessage(assistantToolCalls);
                    if (!string.IsNullOrEmpty(msg.Content))
                        assistantMsg.Content.Add(ChatMessageContentPart.CreateTextPart(msg.Content));
                    sdkMessages.Add(assistantMsg);
                }
                else
                {
                    sdkMessages.Add(new AssistantChatMessage(msg.Content));
                }
            }
            else if (msg.Role.Equals("tool", StringComparison.OrdinalIgnoreCase))
                sdkMessages.Add(new ToolChatMessage(msg.ToolCallId, msg.Content));
        }
        return sdkMessages;
    }

    private static ChatCompletionOptions BuildOptions(List<ToolDefinition> tools, double temperature, int? seed,
        int maxOutputTokens)
    {
        // The bound that makes a runaway impossible rather than interrupted late.
        var options = new ChatCompletionOptions
        {
            Temperature = (float)temperature,
            MaxOutputTokenCount = maxOutputTokens,
        };
        if (seed.HasValue) options.Seed = seed.Value;
        foreach (var t in tools)
            options.Tools.Add(ChatTool.CreateFunctionTool(t.Name, t.Description, BinaryData.FromString(t.ParametersSchema.GetRawText())));
        return options;
    }

    private static JsonElement ParseArgs(string raw)
    {
        try
        {
            using var parsedDoc = JsonDocument.Parse(string.IsNullOrEmpty(raw) ? "{}" : raw);
            return parsedDoc.RootElement.Clone();
        }
        catch
        {
            return default;
        }
    }

    public Task<LlmResponse> ChatAsync(
        string baseUrl,
        string model,
        List<ChatMessage> messages,
        List<ToolDefinition> tools,
        int maxTokens = 16384,
        double temperature = 0.7,
        int? seed = null,
        CancellationToken ct = default)
        // The blocking call reads the same streamed completion with nobody watching it, so --llm-timeout means one thing on both
        // paths: the longest silence tolerated, never a budget for the answer.
        => ChatStreamAsync(baseUrl, model, messages, tools, NullLlmStreamObserver.Instance,
                           maxTokens, temperature, seed, ct);

    public async Task<LlmResponse> ChatStreamAsync(
        string baseUrl,
        string model,
        List<ChatMessage> messages,
        List<ToolDefinition> tools,
        ILlmStreamObserver observer,
        int numCtx = AgentOptions.DefaultNumCtx,
        double temperature = 0.7,
        int? seed = null,
        CancellationToken ct = default)
    {
        using var bounds = new CallBounds(_chatTimeout, ct);
        var acc = new AccumulatingLlmStreamObserver(observer);
        var splitter = new ThinkTagSplitter();
        var toolAcc = new SortedDictionary<int, (string id, string name, StringBuilder args)>();
        LlmUsage? usage = null;
        bool truncated = false;

        try
        {
            var chatClient = BuildClient(baseUrl, model);
            var sdkMessages = MapMessages(messages);
            var options = BuildOptions(tools, temperature, seed, _maxOutputTokens);

            await foreach (var update in chatClient.CompleteChatStreamingAsync(sdkMessages, options, bounds.Token))
            {
                bounds.Heard();

                foreach (var part in update.ContentUpdate)
                {
                    if (!string.IsNullOrEmpty(part.Text)) splitter.Push(part.Text, acc);
                }

                foreach (var tc in update.ToolCallUpdates)
                {
                    if (!toolAcc.TryGetValue(tc.Index, out var entry))
                    {
                        entry = (tc.ToolCallId ?? $"call_{Guid.NewGuid():N}", tc.FunctionName ?? "", new StringBuilder());
                        toolAcc[tc.Index] = entry;
                        if (!string.IsNullOrEmpty(tc.FunctionName)) acc.OnToolCall(tc.FunctionName);
                    }
                    else if (string.IsNullOrEmpty(entry.name) && !string.IsNullOrEmpty(tc.FunctionName))
                    {
                        entry.name = tc.FunctionName;
                        toolAcc[tc.Index] = entry;
                        acc.OnToolCall(tc.FunctionName);
                    }

                    if (tc.FunctionArgumentsUpdate is { } argsChunk)
                        entry.args.Append(argsChunk.ToString());
                }

                if (update.Usage is { } u)
                    usage = new LlmUsage(u.InputTokenCount, u.OutputTokenCount);

                if (update.FinishReason == ChatFinishReason.Length) truncated = true;

                if (acc.RepetitionDetected) return acc.Stopped(RepetitionGuard.DetectedMessage);
            }

            splitter.Flush(acc);

            List<ToolCall>? toolCalls = toolAcc.Count > 0
                ? toolAcc.Values.Select(e => new ToolCall(e.id, e.name, ParseArgs(e.args.ToString()))).ToList()
                : null;

            // A cut-off answer with no tool call is not an answer; a parsed call is usable whatever
            // followed it.
            if (truncated && toolCalls is null)
                return acc.Stopped(TurnLimits.OutputCeilingMessage, usage);

            return new LlmResponse(new ChatMessage("assistant", acc.ContentOrNull, null, toolCalls), true, null, usage, acc.ThinkingOrNull);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (OperationCanceledException) when (bounds.PastDeadline)
        {
            return acc.Stopped(TurnLimits.CallDeadlineMessage(bounds.Deadline));
        }
        catch (OperationCanceledException)
        {
            return LlmResponse.Failed($"The endpoint at {baseUrl} sent no output for {_chatTimeout.TotalSeconds:F0}s.");
        }
        catch (Exception ex)
        {
            return LlmResponse.Failed(ex.Message);
        }
    }
}
