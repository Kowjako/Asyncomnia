using Microsoft.Extensions.DependencyInjection;

namespace Asyncomnia.Messaging.DependencyInjection;

public sealed class AsyncomniaMessagingBuilder
{
    public IServiceCollection Services { get; }

	public AsyncomniaMessagingBuilder(IServiceCollection services)
	{
		Services = services ?? throw new ArgumentNullException(nameof(services));
	}
}