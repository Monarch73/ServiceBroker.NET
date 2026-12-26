using System.Linq.Expressions;
using System.Reflection;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Sagas.Exceptions;

namespace ServiceBroker.Net.Sagas.Configuration;

/// <summary>
/// Builds SQL-translatable parameterized correlation predicates using <see cref="ParameterBox{TProperty}"/>
/// alongside cached compiled getters for in-memory saga matching (zero <c>Reflection.Emit</c>).
/// </summary>
internal static class SagaCorrelationExpressionBuilder
{
    public static Guid ValidateCorrelationId(Guid correlationId, string eventName)
    {
        if (correlationId == Guid.Empty)
        {
            throw new SagaCorrelationException(
                $"Event '{eventName}' resolved Guid.Empty as the saga CorrelationId.");
        }

        return correlationId;
    }

    public static CompiledCorrelationPredicate<TState, TMessage> Build<TState, TMessage, TProperty>(
        Expression<Func<TState, TProperty>> stateProperty,
        Func<ConsumeContext<TMessage>, TProperty> messageSelector)
        where TState : class, ISagaState
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(stateProperty);
        ArgumentNullException.ThrowIfNull(messageSelector);

        ParameterExpression stateParameter = stateProperty.Parameters[0];
        Expression stateMember = stateProperty.Body;
        PropertyInfo valueProperty = typeof(ParameterBox<TProperty>).GetProperty(nameof(ParameterBox<TProperty>.Value))!;
        Func<TState, TProperty> compiledGetter = stateProperty.Compile();

        Expression<Func<TState, bool>>? CreateSqlPredicate(ConsumeContext<TMessage> context)
        {
            TProperty lookupValue = messageSelector(context);
            if (lookupValue is null)
            {
                return null;
            }

            var box = new ParameterBox<TProperty>(lookupValue);
            MemberExpression boxValueAccess = Expression.Property(Expression.Constant(box), valueProperty);
            Expression right = boxValueAccess.Type == stateMember.Type
                ? boxValueAccess
                : Expression.Convert(boxValueAccess, stateMember.Type);
            BinaryExpression equality = Expression.Equal(stateMember, right);
            return Expression.Lambda<Func<TState, bool>>(equality, stateParameter);
        }

        bool MatchesInMemory(TState state, ConsumeContext<TMessage> context)
        {
            TProperty lookupValue = messageSelector(context);
            if (lookupValue is null)
            {
                return false;
            }

            TProperty actualValue = compiledGetter(state);
            return EqualityComparer<TProperty>.Default.Equals(actualValue, lookupValue);
        }

        return new CompiledCorrelationPredicate<TState, TMessage>(CreateSqlPredicate, MatchesInMemory);
    }
}
