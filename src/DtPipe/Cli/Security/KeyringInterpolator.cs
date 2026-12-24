using DtPipe.Cli.Expressions;

namespace DtPipe.Cli.Security;

public sealed class KeyringInterpolator : IHostInterpolator
{
    internal const string Scheme = "keyring://";

    private readonly ISecretsManager _secretsManager;

    public KeyringInterpolator(ISecretsManager secretsManager)
    {
        _secretsManager = secretsManager;
    }

    public Task<string?> TryResolveAsync(string expression, CancellationToken ct)
    {
        if (expression.StartsWith(Scheme, StringComparison.OrdinalIgnoreCase))
        {
            var keyName = expression[Scheme.Length..].Trim();
            if (ReservedAliases.IsReserved(keyName))
                return Task.FromResult<string?>(null);
            return Task.FromResult(_secretsManager.GetSecret(keyName));
        }

        return Task.FromResult<string?>(null);
    }
}
