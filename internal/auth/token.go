package auth

import (
	"fmt"
	"strconv"

	"github.com/golang-jwt/jwt/v5"
)

// ParseAccessToken проверяет JWT и возвращает ID его владельца
func ParseAccessToken(tokenString string, signingKey []byte) (int64, error) {
	// Не проверяем токены с отсутствующим или слишком коротким ключом
	if len(signingKey) < 32 {
		return 0, fmt.Errorf("некорректный ключ проверки JWT")
	}

	// Подготавливаес структуру для полей токена
	var claims jwt.RegisteredClaims

	token, err := jwt.ParseWithClaims(
		tokenString,
		&claims,
		// Библиотека использует этот ключ для проверки подписи
		func(token *jwt.Token) (any, error) {
			return signingKey, nil
		},
		// Разрешаем только выбранный алгоритм
		jwt.WithValidMethods([]string{"HS256"}),
		// Проверяем издателя, получателя и срок действия
		jwt.WithIssuer("health-service"),
		jwt.WithAudience("health-service-api"),
		jwt.WithExpirationRequired(),
	)
	if err != nil || !token.Valid {
		return 0, fmt.Errorf("Недействительный JWT")
	}

	// Используем sub только после успешной проверки токена
	userID, err := strconv.ParseInt(claims.Subject, 10, 64)
	if err != nil || userID <= 0 {
		return 0, fmt.Errorf("некорректный ID пользователя в JWT")
	}

	return userID, nil
}
