using Cohort.Application;
using Cohort.Modules.Retention.Application.Ports;
using Microsoft.Extensions.DependencyInjection;

namespace Cohort.Hosting;

internal sealed class ServiceProviderAnonymiseValueFactoryResolver(IServiceProvider serviceProvider)
    : IAnonymiseValueFactoryResolver
{
    public IAnonymiseValueFactory Resolve(Type factoryType)
    {
        ArgumentNullException.ThrowIfNull(factoryType);

        if (!typeof(IAnonymiseValueFactory).IsAssignableFrom(factoryType))
        {
            throw new ArgumentException(
                $"Factory type '{factoryType.FullName}' does not implement '{nameof(IAnonymiseValueFactory)}'.",
                nameof(factoryType)
            );
        }

        if (serviceProvider.GetService(factoryType) is IAnonymiseValueFactory registered)
        {
            return registered;
        }

        return (IAnonymiseValueFactory)
            ActivatorUtilities.CreateInstance(serviceProvider, factoryType);
    }
}
