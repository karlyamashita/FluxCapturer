using System.Reflection;

namespace FluxCapturer;

internal static class FcVersion
{
    internal static string Value => typeof(FcVersion).Assembly
        .GetCustomAttribute<AssemblyInformationalVersionAttribute>()?
        .InformationalVersion.Split('+')[0]
        ?? typeof(FcVersion).Assembly.GetName().Version?.ToString()
        ?? "unknown";
}
