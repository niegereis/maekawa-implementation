package br.ufop.bcc362.maekawa.store;

/** Protocolo do Cluster Store (TP3, trilha A1): independente do protocolo Maekawa do Sync. */
public enum StoreMessageType {
    /** sync -> store: pedido de escrita em R, identificado por request_id. */
    WRITE,
    /** store (backup) -> sync: "fale com este outro endpoint", quando quem recebeu nao e o primario. */
    REDIRECT,
    /** primario -> backup: propaga uma entrada do log (epoch, seq, op). */
    REPLICATE,
    /** backup -> primario: confirma que persistiu a entrada. */
    REPLICATE_ACK,
    /** store (primario) -> sync: maioria confirmou, R foi atualizado. */
    COMMITTED,
    /** store (primario) -> sync: o quorum nao fechou a tempo; pode ter sido aplicado ou nao. */
    UNKNOWN,
    /** primario -> backups: sinal periodico de vida, carrega a epoca atual. */
    HEARTBEAT,
    /** candidato -> todos os outros: "proponho ser primario nesta epoca", carrega (epoca, ultimo seq). */
    ELECTION,
    /** voto a favor: quem recebeu a ELECTION esta pelo menos tao atualizado quanto o candidato. */
    ELECTION_ACK,
    /** voto contra: quem recebeu a ELECTION tem dados mais completos ou ja esta numa epoca maior. */
    ELECTION_NACK,
    /** novo primario -> todos: fecha a eleicao; quem recebe adota (epoca, primario) mesmo sem ter votado. */
    PROMOTE,
    /** no -> primario: pede o log. op="sync" (novo primario coletando estado) ou "catchup" (backup atrasado). */
    LOG_REQUEST,
    /** resposta a LOG_REQUEST com o log do remetente em entries. */
    LOG_STATE,
    /** novo primario -> membros: o log reconstruido; quem recebe reconcilia o seu com ele. */
    LOG_PUSH,
    /** membro -> primario: reconciliou o log com o LOG_PUSH. Dois de tres (o proprio primario inclui) fecham a sincronizacao. */
    LOG_PUSH_ACK
}
