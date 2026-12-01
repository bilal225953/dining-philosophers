package com.philosophers.common;

/**
 * Message échangé directement entre philosophes en mode TOKEN (partie 3.3).
 * Trois sortes seulement : une demande, un jeton, une libération.
 */
public sealed interface ProtocolMessage permits RequestMessage, TokenMessage, ReleaseMessage {
}
