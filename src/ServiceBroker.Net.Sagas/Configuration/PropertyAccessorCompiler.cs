using System.Linq.Expressions;
using System.Reflection;
using ServiceBroker.Net.Sagas.Exceptions;

namespace ServiceBroker.Net.Sagas.Configuration;

internal static class PropertyAccessorCompiler
{
    public static (Func<TState, TProperty> Getter, Action<TState, TProperty> Setter) CompileReadWrite<TState, TProperty>(
        Expression<Func<TState, TProperty>> propertyExpression,
        string description)
        where TState : class, ISagaState
    {
        ArgumentNullException.ThrowIfNull(propertyExpression);

        if (propertyExpression.Body is not MemberExpression { Member: PropertyInfo propertyInfo } memberExpression
            || memberExpression.Expression != propertyExpression.Parameters[0])
        {
            throw new SagaCorrelationException(
                $"{description} must be a direct property access expression on '{typeof(TState).Name}' (for example, x => x.PropertyName).");
        }

        if (!propertyInfo.CanRead || !propertyInfo.CanWrite)
        {
            throw new SagaCorrelationException(
                $"Property '{typeof(TState).Name}.{propertyInfo.Name}' used for {description} must have both a getter and a setter.");
        }

        Func<TState, TProperty> getter = propertyExpression.Compile();

        ParameterExpression instanceParam = Expression.Parameter(typeof(TState), "state");
        ParameterExpression valueParam = Expression.Parameter(typeof(TProperty), "value");
        BinaryExpression assign = Expression.Assign(Expression.Property(instanceParam, propertyInfo), valueParam);
        Action<TState, TProperty> setter = Expression.Lambda<Action<TState, TProperty>>(assign, instanceParam, valueParam).Compile();

        return (getter, setter);
    }
}
