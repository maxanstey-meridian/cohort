using Cohort.Application;

namespace Cohort.Modules.Retention.Application.Ports;

internal interface IAnonymiseValueFactoryResolver
{
    public IAnonymiseValueFactory Resolve(Type factoryType);
}
